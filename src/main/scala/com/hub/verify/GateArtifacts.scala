package com.hub.verify

import com.hub.batch.SemanticDict
import com.hub.common._
import com.hub.verify.GateRunner.{BLOCK, GateResult, LIMIT, NEED, PASS}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import java.io.OutputStreamWriter
import java.nio.charset.StandardCharsets
import java.sql.Timestamp
import scala.util.Try

/**
 * Gate 产物层：manifest、分区信任、人机报告和版本指纹。
 *
 * 规则判断位于 GateRunner；本文件只负责把统一 GateResult 写成下游读取的产物。
 */
object GateArtifacts {

  private val policyVersion: String = Config.get("gate.policy.version", "gate-v2")

  def writeManifest(
      spark: SparkSession,
      runId: String,
      results: Seq[GateResult],
      contractHash: String,
      fingerprint: String): Unit = {
    val schema = StructType(Seq(
      StructField("run_id", StringType), StructField("stage", StringType),
      StructField("gate_id", StringType), StructField("class", StringType),
      StructField("level", IntegerType), StructField("dt", StringType),
      StructField("status", StringType), StructField("metric_value", DoubleType),
      StructField("threshold", StringType), StructField("action_taken", StringType),
      StructField("approval", StringType), StructField("publish_final", BooleanType),
      StructField("policy_version", StringType), StructField("contract_hash", StringType),
      StructField("input_fingerprint", StringType), StructField("table", StringType),
      StructField("ts", TimestampType), StructField("detail", StringType)))
    val now = new Timestamp(System.currentTimeMillis())
    val rows = results.map(r => Row(
      runId,
      r.stage,
      r.gateId,
      r.category,
      r.level,
      r.dt,
      r.status,
      r.metricValue.map(Double.box).orNull,
      r.threshold,
      r.action,
      r.approval,
      r.status == PASS,
      policyVersion,
      contractHash,
      fingerprint,
      r.table,
      now,
      r.detail))
    val df = spark.createDataFrame(spark.sparkContext.parallelize(rows, 2), schema)
    if (DeltaIO.exists(spark, Lake.opsRunManifest))
      DeltaIO.write(df, Lake.opsRunManifest, Seq("dt"), "append")
    else
      DeltaIO.write(df, Lake.opsRunManifest, Seq("dt"), "overwrite")
  }

  def writePartitionStatus(
      spark: SparkSession,
      runId: String,
      results: Seq[GateResult],
      contractHash: String,
      inputFingerprint: String): Unit = {
    val schema = StructType(Seq(
      StructField("dt", StringType), StructField("table", StringType),
      StructField("status", StringType), StructField("limitations", StringType),
      StructField("policy_version", StringType), StructField("contract_hash", StringType),
      StructField("input_fingerprint", StringType), StructField("run_id", StringType),
      StructField("publish_final", BooleanType), StructField("updated_at", TimestampType)))
    val now = new Timestamp(System.currentTimeMillis())
    val dt = results.headOption.map(_.dt).getOrElse("unknown")

    val direct = results.flatMap { r =>
      expandTable(r.table).map(t => t -> r)
    }.groupBy(_._1).map { case (t, rs) => t -> rs.map(_._2) }

    def statusRank(s: String): Int = s match {
      case BLOCK => 4
      case NEED => 3
      case LIMIT => 2
      case _ => 1
    }

    def worst(ss: Seq[String]): String =
      ss.sortBy(statusRank).lastOption.getOrElse(PASS)

    val rows = canonicalTables.map { table =>
      val directRs = direct.getOrElse(table, Nil)
      val upstreamTables =
        if (table == "ods/events") Nil
        else if (table == "ods/groundtruth") Seq("ods/events")
        else if (table == "verify/heat") Seq("ods/events", "tier0/heat_snapshot")
        else if (table == "verify/attribution") Seq("ods/events", "ods/groundtruth")
        else if (table == "semantic/metric_dict") Nil
        else Seq("ods/events")
      val upstreamStatuses = upstreamTables.map { up =>
        worst(direct.getOrElse(up, Nil).map(_.status))
      }
      val directStatus = worst(directRs.map(_.status))
      val inherited = worst(upstreamStatuses)
      val noDirectStatus = if (directRs.isEmpty) LIMIT else PASS
      val status = worst(Seq(noDirectStatus, directStatus, inherited))
      val ownLimits = directRs.filter(_.status != PASS).map(r => s"${r.gateId}: ${r.detail}")
      val inheritedLimits = upstreamStatuses.filter(_ != PASS).map(s => s"upstream: $s")
      val noDirectGate =
        if (directRs.isEmpty) Seq("no dedicated gate for this table; status inherited from upstream")
        else Nil
      val limits = (ownLimits ++ inheritedLimits ++ noDirectGate).distinct.mkString("; ")
      Row(
        dt,
        table,
        status,
        limits,
        policyVersion,
        contractHash,
        inputFingerprint,
        runId,
        status == PASS,
        now)
    }

    val df = spark.createDataFrame(spark.sparkContext.parallelize(rows, 2), schema)
    if (DeltaIO.exists(spark, Lake.opsPartitionStatus))
      DeltaIO.overwriteWhere(df, Lake.opsPartitionStatus, s"dt = '$dt'")
    else
      DeltaIO.write(df, Lake.opsPartitionStatus, Seq("dt"), "overwrite")
  }

  def writeReports(
      spark: SparkSession,
      runId: String,
      results: Seq[GateResult],
      contractHash: String,
      inputFingerprint: String): Unit = {
    val dir = new Path(s"${Lake.opsReports}/run_id=$runId")
    val fs = dir.getFileSystem(spark.sparkContext.hadoopConfiguration)
    Try {
      fs.mkdirs(dir)
      val json = new OutputStreamWriter(fs.create(new Path(dir, "gate-report.json")), StandardCharsets.UTF_8)
      val generatedAt = new Timestamp(System.currentTimeMillis()).toString
      val limitations = results.filter(_.status != PASS)
        .map(r => s"${r.gateId}: ${r.detail}").distinct
      val approvals = results.filter(_.approval != "safe_auto")
        .map(r => s"${r.gateId}: ${r.approval}").distinct
      json.write("{\"run_id\":\"" + esc(runId) +
        "\",\"generated_at\":\"" + esc(generatedAt) +
        "\",\"policy_version\":\"" + esc(policyVersion) +
        "\",\"contract_hash\":\"" + esc(contractHash) +
        "\",\"input_fingerprint\":\"" + esc(inputFingerprint) +
        "\",\"overall\":\"" + esc(GateRunner.overall(results)) + "\",\"gates\":[")
      json.write(results.map { r =>
        val mv = r.metricValue.map(_.toString).getOrElse("null")
        "{\"id\":\"" + esc(r.gateId) + "\",\"class\":\"" + esc(r.category) +
          "\",\"level\":" + r.level + ",\"table\":\"" + esc(r.table) +
          "\",\"status\":\"" + esc(r.status) + "\",\"metric_value\":" + mv +
          ",\"threshold\":\"" + esc(r.threshold) + "\",\"action\":\"" + esc(r.action) +
          "\",\"approval\":\"" + esc(r.approval) + "\",\"detail\":\"" + esc(r.detail) + "\"}"
      }.mkString(","))
      json.write("],\"limitations\":[" +
        limitations.map(x => "\"" + esc(x) + "\"").mkString(",") +
        "],\"approvals_required\":[" +
        approvals.map(x => "\"" + esc(x) + "\"").mkString(",") + "]}")
      json.close()

      val md = new OutputStreamWriter(fs.create(new Path(dir, "gate-report.md")), StandardCharsets.UTF_8)
      md.write(s"# Gate report $runId\n\n| gate | status | action | detail |\n|---|---|---|---|\n")
      results.foreach(r => md.write(s"| ${r.gateId} | ${r.status} | ${r.action} | ${r.detail} |\n"))
      md.close()
    }.recover { case e => println(s"[Gate] report write skipped: ${e.getMessage}") }
  }

  def contractHash: String = {
    val material = Seq(
      s"event_schema=${Contract.eventSchema.treeString}",
      s"truth_schema=${Contract.truthSchema.treeString}",
      s"seed_user=${Contract.seedUserSchema.treeString}",
      s"seed_item=${Contract.seedItemSchema.treeString}",
      s"seed_edge=${Contract.seedEdgeSchema.treeString}",
      s"metrics=${SemanticDict.definitionFingerprint}",
      s"heat_windows=${Config.heatWindowsMinutes.mkString(",")}",
      s"heat_weights=${Config.heatWeight.toSeq.sortBy(_._1).mkString(",")}",
      s"heat_dwell=${Config.heatDwellFactor}/${Config.heatDwellCapSeconds}",
      s"logic_version=${Config.get("contract.logic.version", "crt-contract-v1")}"
    ).mkString("\n")
    sha256(material)
  }

  def fingerprint(spark: SparkSession, dt: String): String = {
    val material =
      if (dt == "unknown" || !DeltaIO.exists(spark, Lake.odsEvents)) {
        s"dt=$dt;ods=missing"
      } else {
        val ods = DeltaIO.read(spark, Lake.odsEvents).filter(col("dt") === dt)
        val r = ods.agg(
          count(lit(1)).as("rows"),
          countDistinct(col("event_id")).as("distinct_events"),
          min(col("_kafka_offset")).as("min_offset"),
          max(col("_kafka_offset")).as("max_offset"),
          max(col("_ingest_ts")).as("max_ingest_ts")).head()
        s"dt=$dt;rows=${r.getLong(0)};distinct=${r.getLong(1)};" +
          s"minOffset=${Option(r.get(2)).map(_.toString).getOrElse("null")};" +
          s"maxOffset=${Option(r.get(3)).map(_.toString).getOrElse("null")};" +
          s"maxIngest=${Option(r.get(4)).map(_.toString).getOrElse("null")}"
      }
    sha256(material)
  }

  private def sha256(material: String): String =
    java.security.MessageDigest.getInstance("SHA-256")
      .digest(material.getBytes(StandardCharsets.UTF_8))
      .map(b => f"${b & 0xff}%02x").mkString

  private def esc(s: String): String =
    s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n")

  private val canonicalDwdTables = Seq(
    "dwd/exposure", "dwd/click", "dwd/consume", "dwd/interaction",
    "dwd/relation", "dwd/publish", "dwd/session")

  private val canonicalDwsTables = Seq(
    "dws/funnel_hourly", "dws/channel_hourly", "dws/content_daily", "dws/author_daily",
    "dws/relation_daily", "dws/session_daily", "dws/user_daily", "dws/quality_daily",
    "dws/position_daily", "dws/retention_daily", "dws/cold_start_daily")

  private val canonicalTables: Seq[String] = Seq(
    "ods/events", "ods/groundtruth",
    "tier0/heat_snapshot", "tier0/cheat_events",
    "dim/user", "dim/item", "dim/edge") ++
    canonicalDwdTables ++
    canonicalDwsTables ++
    Seq("verify/attribution", "verify/heat", "semantic/metric_dict")

  private def expandTable(table: String): Seq[String] =
    table.split(",").toSeq.map(_.trim).flatMap {
      case "dwd/*" => canonicalDwdTables
      case "dws/*" => canonicalDwsTables
      case "verify/*" => Seq("verify/attribution", "verify/heat")
      case t if canonicalTables.contains(t) => Seq(t)
      case _ => Seq.empty
    }.distinct
}
