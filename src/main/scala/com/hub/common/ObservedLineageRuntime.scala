package com.hub.common

import org.apache.spark.sql.SparkSession

import java.nio.charset.StandardCharsets
import java.nio.file.{AtomicMoveNotSupportedException, Files, Path, Paths, StandardCopyOption}
import java.nio.file.attribute.PosixFilePermissions
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean

/**
 * observed lineage 的运行时配置与状态文件。
 *
 * Spark 血缘事件由官方 OpenLineageSparkListener 产生。这里只负责 CRT 的运行
 * 关联：稳定的 pipeline_run_id、输出文件位置和 status.json。
 */
object ObservedLineageRuntime {

  private val ListenerClass = "io.openlineage.spark.agent.OpenLineageSparkListener"
  private val states = new ConcurrentHashMap[String, RuntimeState]()

  private final case class Settings(
      enabled: Boolean,
      outputDir: Path,
      pipelineRunId: String,
      airflowDagId: Option[String],
      airflowRunId: Option[String],
      component: String,
      longRunning: Boolean,
      namespace: String,
      eventFile: Path,
      statusFile: Path
  )

  private final case class RuntimeState(
      settings: Settings,
      applicationId: String,
      startedAt: String,
      finished: AtomicBoolean
  )

  /**
   * 在 SparkSession 创建前配置官方 Listener。
   *
   * FileTransport 使用追加写；每个 Spark application 使用独立文件，避免多个
   * 容器同时写同一个路径。
   */
  def configure(
      builder: org.apache.spark.sql.SparkSession.Builder,
      appName: String
  ): Unit = {
    val settings = loadSettings(appName)
    if (!settings.enabled) return

    Files.createDirectories(settings.eventFile.getParent)
    builder.config("spark.extraListeners", ListenerClass)
    builder.config("spark.openlineage.transport.type", "file")
    builder.config("spark.openlineage.transport.location", settings.eventFile.toString)
    builder.config("spark.openlineage.namespace", settings.namespace)
  }

  /**
   * SparkSession 创建后记录 application ID，并写 running 状态。
   * 进程退出时如果业务代码没有主动标记完成，状态会落为 stopped。
   */
  def attach(spark: SparkSession): Unit = {
    val settings = loadSettings(spark.sparkContext.appName)
    if (!settings.enabled) return

    val state = RuntimeState(
      settings = settings,
      applicationId = spark.sparkContext.applicationId,
      startedAt = now(),
      finished = new AtomicBoolean(false)
    )
    states.put(state.applicationId, state)
    writeStatus(state, "running")

    Runtime.getRuntime.addShutdownHook(new Thread(
      new Runnable {
        override def run(): Unit = finish(state, "stopped")
      },
      s"crt-observed-lineage-${state.applicationId}"
    ))
  }

  /** 正常结束入口：业务代码应在 spark.stop() 前调用。 */
  def markCompleted(spark: SparkSession): Unit = {
    val state = states.get(spark.sparkContext.applicationId)
    if (state != null) finish(state, "completed")
  }

  private def finish(state: RuntimeState, finalState: String): Unit = {
    if (state.finished.compareAndSet(false, true)) {
      writeStatus(state, finalState)
      states.remove(state.applicationId)
    }
  }

  private def loadSettings(appName: String): Settings = {
    val enabled = env("CRT_OBSERVED_LINEAGE_ENABLED")
      .map(_.toBoolean)
      .getOrElse(Config.getBool("lineage.observed.enabled", false))
    val pipelineRunId = env("CRT_PIPELINE_RUN_ID")
      .filter(_.nonEmpty)
      .getOrElse(java.util.UUID.randomUUID().toString)
    val component = sanitize(
      env("CRT_LINEAGE_COMPONENT").filter(_.nonEmpty).getOrElse(appName)
    )
    val longRunning = env("CRT_OBSERVED_LINEAGE_LONG_RUNNING")
      .map(_.toBoolean)
      .getOrElse(false)
    val baseDir = Paths.get(Config.get("lineage.observed.dir", "/opt/crt/lineage/observed"))
      .resolve(s"pipeline_run_id=${sanitize(pipelineRunId)}")
      .resolve("components")
      .resolve(component)

    Settings(
      enabled = enabled,
      outputDir = baseDir,
      pipelineRunId = pipelineRunId,
      airflowDagId = env("CRT_AIRFLOW_DAG_ID"),
      airflowRunId = env("CRT_AIRFLOW_RUN_ID"),
      component = component,
      longRunning = longRunning,
      namespace = Config.get("lineage.openlineage.namespace", "crt"),
      eventFile = baseDir.resolve("openlineage.ndjson"),
      statusFile = baseDir.resolve("status.json")
    )
  }

  private def writeStatus(state: RuntimeState, runtimeState: String): Unit = {
    val settings = state.settings
    val body =
      s"""{
         |  "schema_version": "crt-observed-lineage-status-v1",
         |  "state": "${escape(runtimeState)}",
         |  "pipeline_run_id": "${escape(settings.pipelineRunId)}",
         |  "airflow_dag_id": ${jsonOption(settings.airflowDagId)},
         |  "airflow_run_id": ${jsonOption(settings.airflowRunId)},
         |  "component": "${escape(settings.component)}",
         |  "long_running": ${settings.longRunning},
         |  "spark_application_id": "${escape(state.applicationId)}",
         |  "namespace": "${escape(settings.namespace)}",
         |  "event_file": "${escape(settings.eventFile.toString)}",
         |  "started_at": "${escape(state.startedAt)}",
         |  "updated_at": "${escape(now())}"
         |}
         |""".stripMargin

    try {
      Files.createDirectories(settings.outputDir)
      val temporary = Files.createTempFile(settings.outputDir, ".status-", ".json")
      Files.write(temporary, body.getBytes(StandardCharsets.UTF_8))
      try {
        Files.move(
          temporary,
          settings.statusFile,
          StandardCopyOption.ATOMIC_MOVE,
          StandardCopyOption.REPLACE_EXISTING
        )
      } catch {
        case _: AtomicMoveNotSupportedException =>
          Files.move(temporary, settings.statusFile, StandardCopyOption.REPLACE_EXISTING)
      }
      try {
        Files.setPosixFilePermissions(
          settings.statusFile,
          PosixFilePermissions.fromString("rw-r--r--")
        )
      } catch {
        case _: UnsupportedOperationException => ()
      }
    } catch {
      case exc: Exception =>
        println(s"[ObservedLineage] status 写入失败：${exc.getMessage}")
        System.out.flush()
    }
  }

  private def env(name: String): Option[String] =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty)

  private def sanitize(value: String): String = {
    val cleaned = value.replaceAll("[^A-Za-z0-9._-]", "-").replaceAll("-+", "-")
    cleaned.stripPrefix("-").stripSuffix("-") match {
      case "" => "unknown"
      case result => result
    }
  }

  private def now(): String =
    DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(Instant.now().atOffset(ZoneOffset.UTC))

  private def jsonOption(value: Option[String]): String =
    value.map(item => "\"" + escape(item) + "\"").getOrElse("null")

  private def escape(value: String): String =
    value
      .replace("\\", "\\\\")
      .replace("\"", "\\\"")
      .replace("\n", "\\n")
      .replace("\r", "\\r")
}
