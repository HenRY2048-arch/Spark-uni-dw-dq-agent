package com.hub.app

import com.hub.common.{Config, Lake, Spark}
import com.hub.stream.{KafkaSource, OdsWriter, Tier0}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQuery

import scala.collection.mutable.ArrayBuffer

/**
 * 入口①：流式作业。默认 combined 在一个 Spark 应用跑三条查询；
 * 实验时可用 stream.role=ods|tier0 将上下游拆成独立 Spark 应用。
 *
 *   Kafka(events) → ODS/events
 *   Kafka(truth)  → ODS/groundtruth
 *   ODS/events    → Tier0（热度/作弊/在线）
 */
object StreamApp {

  def main(args: Array[String]): Unit = {
    val role = Config.get("stream.role", "combined").trim.toLowerCase
    require(
      Set("combined", "ods", "tier0").contains(role),
      s"unsupported stream.role=$role; expected combined, ods, or tier0"
    )

    val appName = if (role == "tier0") "crt-stream-tier0" else "crt-stream-ods"
    val spark = Spark.session(appName)
    println(Config.summary)
    println(s"[StreamApp] role=$role")

    // 本地开发常用：`--reset` 只清本作业自己的 checkpoint（解决"上次被 kill、checkpoint 被占用"）
    if (args.contains("--reset")) resetCheckpoints(spark, role)

    val queries = ArrayBuffer.empty[StreamingQuery]

    if (role == "combined" || role == "ods") {
      val events = KafkaSource.read(spark, Config.topicEvents)
      val truth = KafkaSource.read(spark, Config.topicTruth)
      queries += OdsWriter.writeEvents(events)
      queries += OdsWriter.writeTruth(truth)
    }

    if (role == "combined" || role == "tier0") {
      queries += Tier0.start(spark)
    }

    println(s"[StreamApp] started [role=$role]: ${queries.map(_.name).mkString(" / ")}（Ctrl-C 停止）")
    System.out.flush()
    spark.streams.awaitAnyTermination()
  }

  private def resetCheckpoints(spark: SparkSession, role: String): Unit = {
    val hc = spark.sparkContext.hadoopConfiguration
    val names =
      if (role == "ods") Seq("stream/ods_events", "stream/ods_truth")
      else if (role == "tier0") Seq("stream/tier0")
      else Seq("stream/ods_events", "stream/ods_truth", "stream/tier0")
    names.map(Lake.checkpoint).foreach { p =>
      val path = new org.apache.hadoop.fs.Path(p)
      val fs = path.getFileSystem(hc)
      if (fs.exists(path)) {
        fs.delete(path, true)
        println(s"[StreamApp] checkpoint 已重置：$p")
      }
    }
    System.out.flush()
  }
}
