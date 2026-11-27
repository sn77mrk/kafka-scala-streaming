package bank.streaming

import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Entry point. Reads payments from Kafka (or from a folder of text files, for tests and demos without a broker),
 *  writes four Parquet outputs with their own checkpoints: metrics, rejects (dead letter), large-amount alerts, velocity alerts. */
object StreamingApp {

  final case class Config(
      source: String = "kafka",
      bootstrap: String = "localhost:9092",
      topic: String = "payments.v1",
      input: String = "",
      output: String = "results/out",
      checkpoint: String = "results/checkpoints",
      trigger: String = "availableNow")

  def parseArgs(args: Array[String]): Config = {
    @scala.annotation.tailrec
    def loop(rest: List[String], c: Config): Config = rest match {
      case "--source" :: v :: t     => loop(t, c.copy(source = v))
      case "--bootstrap" :: v :: t  => loop(t, c.copy(bootstrap = v))
      case "--topic" :: v :: t      => loop(t, c.copy(topic = v))
      case "--input" :: v :: t      => loop(t, c.copy(input = v))
      case "--output" :: v :: t     => loop(t, c.copy(output = v))
      case "--checkpoint" :: v :: t => loop(t, c.copy(checkpoint = v))
      case "--trigger" :: v :: t    => loop(t, c.copy(trigger = v))
      case Nil                      => c
      case other :: _               => throw new IllegalArgumentException(s"unknown argument: $other")
    }
    loop(args.toList, Config())
  }

  def source(spark: SparkSession, c: Config): DataFrame = c.source match {
    case "kafka" =>
      spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", c.bootstrap).option("subscribe", c.topic)
        .option("startingOffsets", "earliest").option("failOnDataLoss", "false").load()
        .selectExpr("CAST(value AS STRING) AS value")
    case "files" =>
      require(c.input.nonEmpty, "--input is required for --source files")
      spark.readStream.format("text").load(c.input) // one JSON message per line, column `value`
    case other => throw new IllegalArgumentException(s"unknown source: $other")
  }

  def trigger(name: String): Trigger = name match {
    case "availableNow" => Trigger.AvailableNow()
    case s if s.endsWith("s") => Trigger.ProcessingTime(s.stripSuffix("s").toLong * 1000L)
    case other => throw new IllegalArgumentException(s"unknown trigger: $other")
  }

  /** Starts the four queries and returns them. */
  def start(spark: SparkSession, c: Config): Seq[StreamingQuery] = {
    val parsed = Transforms.parse(source(spark, c))
    val valid = Transforms.dedupe(Transforms.valid(parsed))
    def sink(name: String, df: DataFrame): StreamingQuery =
      df.writeStream.format("parquet").outputMode("append").trigger(trigger(c.trigger))
        .option("path", s"${c.output}/$name").option("checkpointLocation", s"${c.checkpoint}/$name").start()
    Seq(
      sink("metrics", Transforms.metrics(valid)),
      sink("rejects", Transforms.rejects(parsed)),
      sink("alerts_large_amount", Transforms.largeAmountAlerts(valid)),
      sink("alerts_velocity", Transforms.velocityAlerts(valid)))
  }

  def session(): SparkSession =
    SparkSession.builder().appName("kafka-scala-streaming").master(sys.props.getOrElse("spark.master", "local[2]"))
      .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4")
      .config("spark.ui.enabled", "false").config("spark.sql.adaptive.enabled", "false").getOrCreate()

  def main(args: Array[String]): Unit = {
    val spark = session()
    spark.sparkContext.setLogLevel("WARN")
    val queries = start(spark, parseArgs(args))
    queries.foreach(_.awaitTermination())
    spark.stop()
  }
}
