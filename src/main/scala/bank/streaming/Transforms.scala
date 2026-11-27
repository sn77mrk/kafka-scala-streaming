package bank.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{StringType, StructField, StructType}

/** Pure DataFrame logic for the card-payments stream. Works on batch and streaming DataFrames,
 *  so it is unit-tested in batch mode and also run end to end as a stream (see StreamingApp). */
object Transforms {

  /** Message layout. Everything is read as text and parsed with try_* functions, because Spark 4 runs in ANSI mode
   *  and a single bad value must not fail the job. */
  private val CorruptColumn = "_corrupt"
  val PaymentJsonSchema: StructType = StructType(
    (Seq("payment_id", "account_id", "merchant_category", "amount", "currency", "country", "channel", "event_ts") :+ CorruptColumn)
      .map(StructField(_, StringType)))
  /** PERMISSIVE mode puts the original text of an unparseable message into the corrupt-record column
   *  (without it, from_json returns a row of nulls and the message looks like a missing key instead of malformed JSON). */
  private val JsonOptions = Map("mode" -> "PERMISSIVE", "columnNameOfCorruptRecord" -> CorruptColumn)

  val SupportedCurrencies: Seq[String] = Seq("PLN", "EUR", "USD", "GBP")
  val LargeAmountThreshold = 5000
  val VelocityMinPayments = 5

  /** raw has a string column `value` (the Kafka message value). Adds typed columns and `reject_reason`
   *  (null = valid). First rule broken wins: malformed_json, missing_key_field, bad_amount, bad_timestamp, unsupported_currency. */
  def parse(raw: DataFrame): DataFrame = {
    val p = from_json(col("value"), PaymentJsonSchema, JsonOptions)
    val parsed = raw.select(col("value").as("raw_value"), p.as("p"))
      .select(col("raw_value"), col("p._corrupt").isNotNull.as("_malformed"), col("p.*"))
      .withColumn("amount_num", expr("try_cast(amount as decimal(12,2))"))
      .withColumn("event_time", expr("try_to_timestamp(event_ts)"))
      .withColumn("currency", upper(trim(col("currency"))))
    def blank(c: String) = col(c).isNull || trim(col(c)) === ""
    val reason = when(col("_malformed"), "malformed_json")
      .when(blank("payment_id") || blank("account_id"), "missing_key_field")
      .when(col("amount_num").isNull || col("amount_num") <= 0, "bad_amount")
      .when(col("event_time").isNull, "bad_timestamp")
      .when(!col("currency").isin(SupportedCurrencies: _*), "unsupported_currency")
    parsed.withColumn("reject_reason", reason).drop("_malformed", CorruptColumn)
  }

  def valid(parsed: DataFrame): DataFrame =
    parsed.filter(col("reject_reason").isNull)
      .select("payment_id", "account_id", "merchant_category", "amount_num", "currency", "country", "channel", "event_time")

  /** Dead-letter records: the original message plus the reason. */
  def rejects(parsed: DataFrame): DataFrame =
    parsed.filter(col("reject_reason").isNotNull).select("raw_value", "reject_reason")

  /** Kafka is at-least-once: the same payment can arrive twice. Keep one per payment_id within the watermark. */
  def dedupe(validDf: DataFrame, watermark: String = "10 minutes"): DataFrame =
    validDf.withWatermark("event_time", watermark).dropDuplicatesWithinWatermark("payment_id")

  /** 5-minute tumbling windows per merchant category and currency. */
  def metrics(validDf: DataFrame, window5: String = "5 minutes"): DataFrame =
    validDf.groupBy(window(col("event_time"), window5), col("merchant_category"), col("currency"))
      .agg(count(lit(1)).as("payments"),
        sum("amount_num").as("total_amount"),
        max("amount_num").as("max_amount"))
      .select(col("window.start").as("window_start"), col("window.end").as("window_end"),
        col("merchant_category"), col("currency"), col("payments"), col("total_amount"), col("max_amount"))

  /** Stateless rule: a single payment of at least 5000 (any supported currency) is flagged. */
  def largeAmountAlerts(validDf: DataFrame): DataFrame =
    validDf.filter(col("amount_num") >= LargeAmountThreshold)
      .select(col("payment_id"), col("account_id"), col("amount_num"), col("currency"), col("event_time"),
        lit("large_amount").as("rule"))

  /** Velocity rule: 5 or more payments from one account inside a 1-minute window. */
  def velocityAlerts(validDf: DataFrame): DataFrame =
    validDf.groupBy(window(col("event_time"), "1 minute"), col("account_id"))
      .agg(count(lit(1)).as("payments"), sum("amount_num").as("total_amount"))
      .filter(col("payments") >= VelocityMinPayments)
      .select(col("window.start").as("window_start"), col("account_id"), col("payments"), col("total_amount"),
        lit("velocity").as("rule"))
}
