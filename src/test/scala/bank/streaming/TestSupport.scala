package bank.streaming

import java.nio.file.{Files, Path}
import org.apache.spark.sql.{DataFrame, SparkSession}

object TestSupport {
  lazy val spark: SparkSession = {
    val s = StreamingAppSession.create()
    s.sparkContext.setLogLevel("ERROR")
    s
  }

  /** One JSON payment message. amount is passed as a string so tests can send bad values. */
  def msg(id: String, account: String, amount: String, ts: String, currency: String = "PLN",
          category: String = "grocery"): String =
    s"""{"payment_id":"$id","account_id":"$account","merchant_category":"$category","amount":"$amount","currency":"$currency","country":"PL","channel":"card","event_ts":"$ts"}"""

  def rawDf(lines: Seq[String]): DataFrame = {
    val s = spark
    import s.implicits._
    lines.toDF("value")
  }

  def tempDir(prefix: String): Path = Files.createTempDirectory(prefix)
}

object StreamingAppSession {
  def create(): SparkSession = StreamingApp.session()
}
