package bank.streaming

import org.apache.spark.sql.functions._
import org.scalatest.funsuite.AnyFunSuite
import TestSupport._

class TransformsSpec extends AnyFunSuite {

  private def reasons(lines: Seq[String]): Map[String, Long] =
    Transforms.parse(rawDf(lines)).filter(col("reject_reason").isNotNull)
      .groupBy("reject_reason").count().collect().map(r => r.getString(0) -> r.getLong(1)).toMap

  test("each kind of bad message gets its own reject reason") {
    val lines = Seq(
      msg("P1", "A1", "12.50", "2026-11-26T10:00:00Z"),
      "this is not json",
      msg("", "A1", "10", "2026-11-26T10:00:00Z"),
      msg("P3", "A1", "abc", "2026-11-26T10:00:00Z"),
      msg("P4", "A1", "-5", "2026-11-26T10:00:00Z"),
      msg("P5", "A1", "0", "2026-11-26T10:00:00Z"),
      msg("P6", "A1", "10", "yesterday"),
      msg("P7", "A1", "10", "2026-11-26T10:00:00Z", currency = "XYZ"))
    val got = reasons(lines)
    assert(got == Map("malformed_json" -> 1L, "missing_key_field" -> 1L, "bad_amount" -> 3L,
      "bad_timestamp" -> 1L, "unsupported_currency" -> 1L), got)
    assert(Transforms.valid(Transforms.parse(rawDf(lines))).count() == 1L)
  }

  test("currency is normalised and a JSON number is accepted as amount") {
    val line = """{"payment_id":"P1","account_id":"A1","merchant_category":"fuel","amount":20.5,"currency":" eur ","event_ts":"2026-11-26T10:00:00Z"}"""
    val row = Transforms.valid(Transforms.parse(rawDf(Seq(line)))).collect().head
    assert(row.getAs[String]("currency") == "EUR")
    assert(row.getAs[java.math.BigDecimal]("amount_num").doubleValue() == 20.5)
  }

  test("rejects keep the original message for the dead-letter output") {
    val rej = Transforms.rejects(Transforms.parse(rawDf(Seq("garbage")))).collect().head
    assert(rej.getString(0) == "garbage" && rej.getString(1) == "malformed_json", rej)
  }

  test("metrics aggregate per 5-minute window, category and currency") {
    val v = Transforms.valid(Transforms.parse(rawDf(Seq(
      msg("P1", "A1", "10.00", "2026-11-26T10:01:00Z"),
      msg("P2", "A2", "30.00", "2026-11-26T10:04:59Z"),
      msg("P3", "A3", "5.00", "2026-11-26T10:05:00Z"),
      msg("P4", "A4", "99.00", "2026-11-26T10:02:00Z", category = "fuel")))))
    val m = Transforms.metrics(v).withColumn("hhmm", date_format(col("window_start"), "HH:mm")).collect().map(r =>
      (r.getAs[String]("hhmm"), r.getAs[String]("merchant_category"),
        r.getAs[Long]("payments"), r.getAs[java.math.BigDecimal]("total_amount").doubleValue())).toSet
    assert(m == Set(("10:00", "grocery", 2L, 40.0), ("10:05", "grocery", 1L, 5.0), ("10:00", "fuel", 1L, 99.0)), m)
  }

  test("large-amount rule triggers at exactly 5000 and not below") {
    val v = Transforms.valid(Transforms.parse(rawDf(Seq(
      msg("P1", "A1", "5000.00", "2026-11-26T10:00:00Z"),
      msg("P2", "A1", "4999.99", "2026-11-26T10:00:00Z")))))
    assert(Transforms.largeAmountAlerts(v).collect().map(_.getAs[String]("payment_id")).toSeq == Seq("P1"))
  }

  test("velocity rule needs 5 payments inside one minute from the same account") {
    def burst(acc: String, n: Int, start: Int): Seq[String] =
      (0 until n).map(i => msg(s"$acc-$i", acc, "10", f"2026-11-26T10:00:${start + i * 5}%02dZ"))
    val lines = burst("FAST", 5, 0) ++ burst("SLOW", 4, 0) ++
      Seq(msg("SPLIT-0", "SPLIT", "10", "2026-11-26T10:00:50Z"), msg("SPLIT-1", "SPLIT", "10", "2026-11-26T10:00:55Z"),
        msg("SPLIT-2", "SPLIT", "10", "2026-11-26T10:01:00Z"), msg("SPLIT-3", "SPLIT", "10", "2026-11-26T10:01:05Z"),
        msg("SPLIT-4", "SPLIT", "10", "2026-11-26T10:01:10Z"))
    val v = Transforms.valid(Transforms.parse(rawDf(lines)))
    val flagged = Transforms.velocityAlerts(v).collect().map(r => r.getAs[String]("account_id") -> r.getAs[Long]("payments")).toMap
    assert(flagged == Map("FAST" -> 5L)) // SLOW has 4; SPLIT has 2 + 3 across two windows
  }
}
