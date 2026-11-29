// Gate v2 验收：检查最近一次完整 Gate run 是否只包含决议后的 9 条规则。
import com.hub.common._
import org.apache.spark.sql.functions._

val spark = Spark.session("crt-verify-gate-v2")
spark.sparkContext.setLogLevel("WARN")

def say(s: String): Unit = { println(s); System.out.flush() }

val expected = Seq(
  "DR-1-01",
  "IV-1-01",
  "IV-1-02",
  "IV-1-03",
  "IV-1-04",
  "IV-2-01",
  "IV-2-03",
  "RC-2-01",
  "RC-2-02")

say("=" * 90)
say("Gate v2 expected rules")
expected.foreach(say)

if (!DeltaIO.exists(spark, Lake.opsRunManifest)) {
  say("run_manifest missing; run GateApp --stage all first")
  spark.stop()
  System.exit(2)
}

val manifest = DeltaIO.read(spark, Lake.opsRunManifest)
val runs = manifest.groupBy("run_id")
  .agg(
    countDistinct("gate_id").as("rule_count"),
    max("ts").as("last_ts"),
    collect_set("gate_id").as("gate_ids"))
  .orderBy(desc("last_ts"))

val complete = runs.filter(col("rule_count") === expected.size).limit(1).collect()
if (complete.isEmpty) {
  say("no complete Gate v2 run found; run GateApp --stage all first")
  spark.stop()
  System.exit(2)
}

val row = complete.head
val runId = row.getString(row.fieldIndex("run_id"))
val actual = row.getSeq[String](row.fieldIndex("gate_ids")).sorted
val missing = expected.filterNot(actual.contains)
val unexpected = actual.filterNot(expected.contains)

say("=" * 90)
say(s"latest complete run_id=$runId")
say(s"actual rules=${actual.mkString(",")}")
say(s"missing=${missing.mkString(",")}")
say(s"unexpected=${unexpected.mkString(",")}")

if (DeltaIO.exists(spark, Lake.opsPartitionStatus)) {
  val status = DeltaIO.read(spark, Lake.opsPartitionStatus).filter(col("run_id") === runId)
  say(s"partition_status rows=${status.count()}")
  status.groupBy("status").count().orderBy("status").collect()
    .foreach(r => say(s"  ${r.getString(0)} -> ${r.getLong(1)}"))
}

val ok = missing.isEmpty && unexpected.isEmpty
say(if (ok) "GATE_V2_RULE_SET_OK" else "GATE_V2_RULE_SET_MISMATCH")
spark.stop()
System.exit(if (ok) 0 else 1)
