package com.hub.verify

import com.hub.common._
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._


object GateRunner {
  // 四种决定
  val PASS = "pass"
  val LIMIT = "pass_with_limitations"
  val NEED = "needs_confirmation"
  val BLOCK = "blocked"

  final case class GateResult(
      stage: String,
      gateId: String,
      category: String,
      level: Int,
      dt: String,
      status: String,
      metricValue: Option[Double],
      threshold: String,
      action: String,
      table: String,
      detail: String = "",
      approval: String = "safe_auto")

  private val v02Rel: Double = Config.getDouble("gate.v02.rel.diff", 1e-9)
  private val rcMatch: Double = Config.getDouble("gate.rc.match.rate", 0.99)
  private val rcRecall: Double = Config.getDouble("gate.rc.recall", 0.999)

  /**
   * stage 累积：
   *   dr     -> DR
   *   dwd    -> DR + IV-1
   *   dws    -> DR + IV-1 + IV-2
   *   verify -> DR + IV-1 + IV-2 + RC
   *   all    -> 与 verify 相同
   */
  def run(spark: SparkSession, stage: String, targetDtOpt: Option[String]): Seq[GateResult] = {
    val targetDt = targetDtOpt.orElse(maxDtOption(spark, Lake.odsEvents)).getOrElse("unknown")
    val dr = readiness(spark, targetDt)

    // 输入不可用时，不继续执行依赖业务列的下游检查。
    if (dr.exists(_.status == BLOCK)) return dr

    stage match {
      case "dr" => dr
      case "dwd" => dr ++ dwdIntegrity(spark, targetDt)
      case "dws" => dr ++ dwdIntegrity(spark, targetDt) ++ dwsConservation(spark, targetDt)
      case "verify" | "all" =>
        dr ++ dwdIntegrity(spark, targetDt) ++
          dwsConservation(spark, targetDt) ++ reconcileChecks(spark, targetDt)
      case other => throw new IllegalArgumentException(
        s"unsupported Gate stage: $other; expected dr|dwd|dws|verify|all")
    }
  }


  private def readiness(spark: SparkSession, dt: String): Seq[GateResult] = {
    val exists = dt != "unknown" && DeltaIO.exists(spark, Lake.odsEvents)
    val n = if (exists) read(spark, Lake.odsEvents).filter(col("dt") === dt).count() else 0L
    val status = if (n > 0) PASS else BLOCK
    Seq(GateResult(
      "dr",
      "DR-1-01",
      "DR",
      1,
      dt,
      status,
      Some(n.toDouble),
      "> 0",
      if (status == PASS) "G4" else "G0",
      "ods/events",
      s"目标日可读取事件数=$n"
    ))
  }


  private def dwdIntegrity(spark: SparkSession, dt: String): Seq[GateResult] =
    exposureInvariant(spark, dt) ++
      sourceLinkage(spark, dt) ++
      consumePairing(spark, dt) ++
      dimResolution(spark, dt)

  private def exposureInvariant(spark: SparkSession, dt: String): Seq[GateResult] = {
    val expectedOpt =
      if (!DeltaIO.exists(spark, Lake.odsEvents)) None
      else {
        val ods = read(spark, Lake.odsEvents)
          .filter(col("dt") === dt)
          .dropDuplicates("event_id")
        val expected = ods.filter(col("event_type") === "exposure_batch")
          .agg(sum(size(col("items"))).cast("long").as("v"))
          .head()
        Some(optLong(expected, "v"))
      }
    val actualOpt = targetCount(spark, Lake.dwdExposure, dt)

    (expectedOpt, actualOpt) match {
      case (Some(expected), Some(actual)) =>
        val ok = actual == expected
        Seq(GateResult(
          "dwd",
          "IV-1-01",
          "IV",
          1,
          dt,
          if (ok) PASS else BLOCK,
          Some(actual.toDouble),
          s"= $expected",
          if (ok) "G4" else "G0",
          "dwd/exposure",
          s"展开=$actual, Σitems=$expected"
        ))
      case _ =>
        Seq(blocked(
          "dwd",
          "IV-1-01",
          "IV",
          1,
          dt,
          "dwd/exposure",
          "无法读取 ODS 曝光批次或 DWD 曝光表"))
    }
  }

  private def sourceLinkage(spark: SparkSession, dt: String): Seq[GateResult] = {
    val required = Seq(Lake.dwdExposure, Lake.dwdClick, Lake.dwdInteraction)
    val missing = required.filterNot(DeltaIO.exists(spark, _))
    if (missing.nonEmpty) {
      return Seq(blocked(
        "dwd",
        "IV-1-02",
        "IV",
        1,
        dt,
        "dwd/click,dwd/interaction",
        s"缺少输入表：${missing.mkString(",")}"))
    }

    val exposureKeys = read(spark, Lake.dwdExposure)
      .filter(col("batch_id").isNotNull)
      .select("user_id", "session_id", "batch_id")
      .distinct()

    val clickKeys = read(spark, Lake.dwdClick)
      .filter(col("dt") === dt && col("batch_id").isNotNull)
      .select(
        col("event_id"),
        lit("dwd/click").as("source_table"),
        col("user_id"),
        col("session_id"),
        col("batch_id"))

    val interactionKeys = read(spark, Lake.dwdInteraction)
      .filter(col("dt") === dt && col("batch_id").isNotNull)
      .select(
        col("event_id"),
        lit("dwd/interaction").as("source_table"),
        col("user_id"),
        col("session_id"),
        col("batch_id"))

    val unresolved = clickKeys.unionByName(interactionKeys)
      .join(exposureKeys, Seq("user_id", "session_id", "batch_id"), "left_anti")
      .count()

    val ok = unresolved == 0
    Seq(GateResult(
      "dwd",
      "IV-1-02",
      "IV",
      1,
      dt,
      if (ok) PASS else BLOCK,
      Some(unresolved.toDouble),
      "= 0",
      if (ok) "G4" else "G0",
      "dwd/click,dwd/interaction",
      s"无法回查曝光批次的点击/互动行=$unresolved"
    ))
  }

  private def consumePairing(spark: SparkSession, dt: String): Seq[GateResult] = {
    if (!DeltaIO.exists(spark, Lake.odsEvents) || !DeltaIO.exists(spark, Lake.dwdConsume)) {
      return Seq(blocked(
        "dwd",
        "IV-1-03",
        "IV",
        1,
        dt,
        "dwd/consume",
        "缺少 ods/events 或 dwd/consume"))
    }

    val events = read(spark, Lake.odsEvents).dropDuplicates("event_id")

    // enter 允许来自目标日之前，以覆盖跨日会话；leave 仍以目标日为准。
    val enters = events.filter(col("event_type") === "enter_item")
      .select(
        col("user_id"),
        col("session_id"),
        col("item_id"),
        col("event_ts").as("enter_ts"))

    val leaves = events.filter(col("event_type") === "leave_item")
      .filter(col("dt") === dt)
      .select(
        col("event_id").as("leave_event_id"),
        col("user_id"),
        col("session_id"),
        col("item_id"),
        col("event_ts").as("leave_ts"))

    val matchedLeaves = leaves
      .join(enters, Seq("user_id", "session_id", "item_id"))
      .filter(col("enter_ts") < col("leave_ts"))
      .select("leave_event_id")
      .distinct()

    val leaveCount = leaves.count()
    val expectedPairs = matchedLeaves.count()
    val orphanLeaves = leaveCount - expectedPairs
    val actualPairs = targetCount(spark, Lake.dwdConsume, dt).getOrElse(0L)
    val ok = orphanLeaves == 0 && actualPairs == expectedPairs

    Seq(GateResult(
      "dwd",
      "IV-1-03",
      "IV",
      1,
      dt,
      if (ok) PASS else BLOCK,
      Some(orphanLeaves.toDouble),
      "orphan=0 & dwd_consume=matched",
      if (ok) "G4" else "G0",
      "dwd/consume",
      s"leave=$leaveCount matched=$expectedPairs orphan=$orphanLeaves dwd_consume=$actualPairs"
    ))
  }

  private def dimResolution(spark: SparkSession, dt: String): Seq[GateResult] = {
    val itemTables = Seq(
      "dwd/exposure" -> Lake.dwdExposure,
      "dwd/click" -> Lake.dwdClick,
      "dwd/consume" -> Lake.dwdConsume,
      "dwd/interaction" -> Lake.dwdInteraction)
    val required = itemTables.map(_._2) ++ Seq(Lake.dwdRelation, Lake.dimItem, Lake.dimUser)
    val missing = required.filterNot(DeltaIO.exists(spark, _))
    if (missing.nonEmpty) {
      return Seq(blocked(
        "dwd",
        "IV-1-04",
        "IV",
        1,
        dt,
        "dwd/exposure,dwd/click,dwd/consume,dwd/interaction,dwd/relation",
        s"缺少输入表：${missing.mkString(",")}"))
    }

    val dimItems = read(spark, Lake.dimItem)
      .filter(col("item_id").isNotNull)
      .select("item_id")
      .distinct()
    val dimUsers = read(spark, Lake.dimUser)
      .filter(col("user_id").isNotNull)
      .select("user_id")
      .distinct()

    val unresolvedItems = itemTables.map { case (name, path) =>
      val n = read(spark, path)
        .filter(col("dt") === dt && col("item_id").isNotNull)
        .select("item_id")
        .distinct()
        .join(dimItems, Seq("item_id"), "left_anti")
        .count()
      name -> n
    }

    val unresolvedTargets = read(spark, Lake.dwdRelation)
      .filter(col("dt") === dt && col("action") === "follow" && col("target_user_id").isNotNull)
      .select(col("target_user_id").as("user_id"))
      .distinct()
      .join(dimUsers, Seq("user_id"), "left_anti")
      .count()

    val totalUnresolved = unresolvedItems.map(_._2).sum + unresolvedTargets
    val ok = totalUnresolved == 0
    val detail =
      unresolvedItems.map { case (name, n) => s"$name=$n" }.mkString(",") +
        s",follow_target_user=$unresolvedTargets"

    Seq(GateResult(
      "dwd",
      "IV-1-04",
      "IV",
      1,
      dt,
      if (ok) PASS else BLOCK,
      Some(totalUnresolved.toDouble),
      "= 0",
      if (ok) "G4" else "G0",
      "dwd/exposure,dwd/click,dwd/consume,dwd/interaction,dwd/relation",
      s"无法解析的 DISTINCT 业务键：$detail"
    ))
  }

  

  private def dwsConservation(spark: SparkSession, dt: String): Seq[GateResult] = {
    val exposureOpt = targetCount(spark, Lake.dwdExposure, dt)
    val clickOpt = targetCount(spark, Lake.dwdClick, dt)
    val consumeOpt = targetCount(spark, Lake.dwdConsume, dt)
    val interactOpt = targetCount(spark, Lake.dwdInteraction, dt)
    val funnel =
      if (DeltaIO.exists(spark, Lake.dwsFunnelHourly))
        Some(read(spark, Lake.dwsFunnelHourly).filter(col("dt") === dt))
      else None
    val author =
      if (DeltaIO.exists(spark, Lake.dwsAuthorDaily))
        Some(read(spark, Lake.dwsAuthorDaily).filter(col("dt") === dt))
      else None

    val iv201 =
      (exposureOpt, clickOpt, consumeOpt, interactOpt, funnel) match {
        case (Some(exposure), Some(click), Some(consume), Some(interact), Some(f)) =>
          val fe = longValue(f, "exposure_cnt")
          val fc = longValue(f, "click_cnt")
          val fs = longValue(f, "consume_cnt")
          val fi = longValue(f, "interact_cnt")
          val ok = fe == exposure && fc == click && fs == consume && fi == interact
          GateResult(
            "dws",
            "IV-2-01",
            "IV",
            2,
            dt,
            if (ok) PASS else BLOCK,
            Some((fe + fc + fs + fi).toDouble),
            "funnel = dwd",
            if (ok) "G4" else "G0",
            "dws/funnel_hourly",
            s"exposure=$fe/$exposure click=$fc/$click consume=$fs/$consume interact=$fi/$interact")
        case _ =>
          blocked(
            "dws",
            "IV-2-01",
            "IV",
            2,
            dt,
            "dws/funnel_hourly",
            "缺少 DWD 四表或 dws/funnel_hourly")
      }

    val iv203 =
      (exposureOpt, author) match {
        case (Some(exposure), Some(a)) =>
          val authorExp = longValue(a, "exposure_cnt")
          val ok = authorExp == exposure
          GateResult(
            "dws",
            "IV-2-03",
            "IV",
            2,
            dt,
            if (ok) PASS else BLOCK,
            Some(authorExp.toDouble),
            s"= $exposure",
            if (ok) "G4" else "G0",
            "dws/author_daily",
            s"作者曝光加总=$authorExp, DWD 曝光=$exposure")
        case _ =>
          blocked(
            "dws",
            "IV-2-03",
            "IV",
            2,
            dt,
            "dws/author_daily",
            "缺少 dwd/exposure 或 dws/author_daily")
      }

    Seq(iv201, iv203)
  }

  

  private def reconcileChecks(spark: SparkSession, dt: String): Seq[GateResult] = {
    val rc201 =
      if (!DeltaIO.exists(spark, Lake.verifyAttribution)) {
        blocked(
          "verify",
          "RC-2-01",
          "RC",
          2,
          dt,
          "verify/attribution",
          "缺少 verify/attribution")
      } else {
        val va = read(spark, Lake.verifyAttribution).filter(col("dt") === dt)
        val row = va.agg(
          sum("total_cnt").as("total"),
          sum("joined_cnt").as("joined"),
          sum("matched_cnt").as("matched"),
          sum("missing_cnt").as("missing")).head()
        val total = optLong(row, "total")
        val joined = optLong(row, "joined")
        val matched = optLong(row, "matched")
        val missing = optLong(row, "missing")
        val matchRate = if (joined == 0) 0.0 else matched.toDouble / joined
        val recall = if (total == 0) 0.0 else joined.toDouble / total
        val status =
          if (total == 0) BLOCK
          else if (matchRate >= rcMatch && missing == 0) PASS
          else if (matchRate >= rcMatch && recall >= rcRecall) LIMIT
          else BLOCK
        GateResult(
          "verify",
          "RC-2-01",
          "RC",
          2,
          dt,
          status,
          Some(matchRate),
          s"match>=$rcMatch & missing=0",
          if (status == PASS) "G4" else if (status == LIMIT) "G2" else "G0",
          "verify/attribution",
          s"total=$total joined=$joined matched=$matched missing=$missing recall=$recall")
      }

    val rc202 =
      if (!DeltaIO.exists(spark, Lake.verifyHeat)) {
        GateResult(
          "verify",
          "RC-2-02",
          "RC",
          2,
          dt,
          LIMIT,
          Some(0.0),
          s"rel_diff<=$v02Rel",
          "G3",
          "verify/heat",
          "缺少 verify/heat")
      } else {
        val heat = read(spark, Lake.verifyHeat).filter(col("dt") === dt)
        if (heat.limit(1).count() == 0) {
          GateResult(
            "verify",
            "RC-2-02",
            "RC",
            2,
            dt,
            LIMIT,
            Some(0.0),
            s"rel_diff<=$v02Rel",
            "G3",
            "verify/heat",
            "目标日无热度对账行")
        } else {
          val maxRel = maxDouble(heat, "rel_diff")
          val nullRel = heat.filter(col("rel_diff").isNull).count()
          val ok = maxRel.exists(_ <= v02Rel) && nullRel == 0
          GateResult(
            "verify",
            "RC-2-02",
            "RC",
            2,
            dt,
            if (ok) PASS else LIMIT,
            maxRel,
            s"rel_diff<=$v02Rel",
            "G3",
            "verify/heat",
            s"max_rel_diff=${maxRel.getOrElse(Double.NaN)} null_rel_diff_rows=$nullRel")
        }
      }

    Seq(rc201, rc202)
  }

  def overall(results: Seq[GateResult]): String =
    if (results.exists(_.status == BLOCK)) BLOCK
    else if (results.exists(_.status == NEED)) NEED
    else if (results.exists(_.status == LIMIT)) LIMIT
    else PASS

  private def read(spark: SparkSession, path: String): DataFrame =
    DeltaIO.read(spark, path)

  private def targetCount(spark: SparkSession, path: String, dt: String): Option[Long] = {
    if (!DeltaIO.exists(spark, path)) None
    else Some(read(spark, path).filter(col("dt") === dt).count())
  }

  private def longValue(df: DataFrame, column: String): Long = {
    val row = df.agg(sum(col(column)).cast("long").as("v")).head()
    optLong(row, "v")
  }

  private def optLong(row: Row, name: String): Long =
    Option(row.getAs[Any](name)).collect { case n: Number => n.longValue() }.getOrElse(0L)

  private def maxDouble(df: DataFrame, column: String): Option[Double] = {
    val value = df.agg(max(col(column)).as("v")).head().get(0)
    Option(value).collect { case n: Number => n.doubleValue() }
  }

  private def maxDtOption(spark: SparkSession, path: String): Option[String] = {
    if (!DeltaIO.exists(spark, path)) None
    else {
      val row = read(spark, path).agg(max("dt").as("dt")).head()
      Option(row.getString(0))
    }
  }

  private def blocked(
      stage: String,
      id: String,
      category: String,
      level: Int,
      dt: String,
      table: String,
      detail: String): GateResult =
    GateResult(stage, id, category, level, dt, BLOCK, None, "required inputs available", "G0", table, detail)

}
