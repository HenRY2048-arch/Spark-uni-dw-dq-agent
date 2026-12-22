package com.hub.stream

import com.hub.common.{DeltaIO, Lake}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.StreamingQuery

/**
 * 流⓪：Kafka → raw/events（解析前原样落盘）。
 *
 * 纪律：
 *  1) 只保留 Kafka value 和元数据，不解析业务 JSON；
 *  2) 按 ingest_dt（入湖日期）分区，坏事件不依赖业务 ts；
 *  3) append-only，不去重、不过滤；重复由读取侧按 partition/offset 处理。
 */
object RawWriter {

  def writeEvents(raw: DataFrame): StreamingQuery =
    raw.writeStream
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        val landed = batch
          .withColumn("_ingest_ts", current_timestamp())
          .withColumn("ingest_dt", to_date(col("_ingest_ts")))
          .withColumnRenamed("value", "raw_value")
        DeltaIO.write(landed, Lake.rawEvents, Seq("ingest_dt"), "append")
        println(s"[RAW] events batch=$batchId rows=${landed.count()}")
        System.out.flush()
      }
      .option("checkpointLocation", Lake.checkpoint("stream/raw_events"))
      .queryName("raw_events")
      .start()
}
