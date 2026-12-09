// Gate 入口所在包。
package com.hub.app

// Config 提供配置汇总；Spark 提供统一 SparkSession。
import com.hub.common.{Config, ObservedLineageRuntime, Spark}
// GateRunner 包含数仓运行正确性检查与结果汇总逻辑。
import com.hub.verify.{GateArtifacts, GateRunner}

// UUID 用来给每次 Gate 运行生成唯一 runId。
import java.util.UUID

/**
 * 入口④：数仓运行正确性 Gate 执行器。
 *
 * 调用链：
 *   Airflow BashOperator
 *     -> infra/scripts/run_warehouse.sh
 *       -> GateApp
 *         -> GateRunner.run()
 *         -> 写 manifest/partition_status/reports
 *         -> 映射退出码
 *
 * GateApp 不实现具体断言；断言在 GateRunner.scala。
 */
object GateApp {

  def main(args: Array[String]): Unit = {
    // 默认跑全部检查组。
    var stage = "all"
    // 默认不指定日期；GateRunner 会从 ODS 最大 dt 推导。
    var dt: Option[String] = None
    // 参数扫描游标。
    var i = 0

    // 扫描所有命令行参数。
    while (i < args.length) {
      args(i) match {
        // --stage dr|dwd|dws|verify|all
        case "--stage" if i + 1 < args.length => stage = args(i + 1); i += 2
        // --dt YYYY-MM-DD；用于指定目标事件天。
        case "--dt" if i + 1 < args.length => dt = Some(args(i + 1)); i += 2
        // 旧参数（如 --days/--wait）不再静默接受，避免误以为仍然生效。
        case other =>
          System.err.println(s"[GateApp] unknown argument: $other")
          System.exit(2)
      }
    }

    val validStages = Set("dr", "dwd", "dws", "verify", "all")
    if (!validStages.contains(stage)) {
      System.err.println(s"[GateApp] invalid stage=$stage; expected ${validStages.toSeq.sorted.mkString("|")}")
      System.exit(2)
    }

    // 创建 Gate 用 SparkSession。
    val spark = Spark.session("crt-gate")
    // 打印配置摘要，先确认存储路径和时区。
    println(Config.summary)
    // 打印本次参数，排查“到底跑了哪天/哪个 stage”。
    println(s"[GateApp] stage=$stage dt=${dt.getOrElse("max")}")

    // 每次运行生成唯一 runId；所有 manifest 行共用它。
    val runId = "gate-" + UUID.randomUUID().toString.replace("-", "").take(12)

    // 根据 stage 选择检查组并返回 GateResult 列表。
    val results = GateRunner.run(spark, stage, dt)

    // 打印每条 GateResult 的一行摘要。
    results.foreach { r =>
      println(f"[GATE] ${r.gateId}%-10s ${r.status}%-22s ${r.action}%-3s ${r.table}%-24s ${r.detail}")
    }

    // 取结果中的 dt；若结果为空，退回参数或 unknown。
    val targetDt = results.headOption.map(_.dt).getOrElse(dt.getOrElse("unknown"))

    // 口径与输入指纹在本次运行内只计算一次，清单/状态/报告共用。
    val contractHash = GateArtifacts.contractHash
    val inputFingerprint = GateArtifacts.fingerprint(spark, targetDt)

    // 写一行一条 gate 的审计清单。
    GateArtifacts.writeManifest(spark, runId, results, contractHash, inputFingerprint)
    // 按 dt × table 写完整的逐表信任状态。
    GateArtifacts.writePartitionStatus(spark, runId, results, contractHash, inputFingerprint)
    // 写人读 JSON/MD 报告。
    GateArtifacts.writeReports(spark, runId, results, contractHash, inputFingerprint)

    // 汇总全部结果的总体状态。
    val overall = GateRunner.overall(results)
    println(s"[GateApp] runId=$runId overall=$overall")
    System.out.flush()
    ObservedLineageRuntime.markCompleted(spark)
    // 先释放 Spark，再决定进程退出码。
    spark.stop()

    // 退出码约定：
    //   blocked -> 1
    //   needs_confirmation -> 2（等待人工处理）
    //   其它（pass / limitation / G3） -> 0
    overall match {
      case GateRunner.BLOCK => System.exit(1)
      case GateRunner.NEED => System.exit(2)
      case _ => System.exit(0)
    }

  }
}
