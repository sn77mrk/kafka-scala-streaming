package bank.streaming

import java.nio.file.{Files, Paths}
import org.apache.spark.sql.functions._

/** Reads the Parquet outputs and writes results/DEMO.md.   sbt "runMain bank.streaming.Report results/out" */
object Report {
  def main(args: Array[String]): Unit = {
    val out = if (args.nonEmpty) args(0) else "results/out"
    val spark = StreamingApp.session()
    spark.sparkContext.setLogLevel("WARN")
    def read(n: String) = spark.read.parquet(s"$out/$n")
    val metrics = read("metrics"); val rejects = read("rejects")
    val large = read("alerts_large_amount"); val velocity = read("alerts_velocity")
    val byReason = rejects.groupBy("reject_reason").count().orderBy("reject_reason").collect().map(r => s"| ${r.getString(0)} | ${r.getLong(1)} |")
    val topCat = metrics.groupBy("merchant_category").agg(sum("payments").as("payments"), sum("total_amount").as("total"))
      .orderBy(desc("total")).collect().map(r => f"| ${r.getString(0)} | ${r.getLong(1)} | ${r.getDecimal(2)} |")
    val md = Seq("# Streaming run", "",
      s"Output folder: `$out`", "",
      "| output | rows |", "|---|---|",
      s"| metrics (5-minute windows closed by the watermark) | ${metrics.count()} |",
      s"| rejects (dead letters) | ${rejects.count()} |",
      s"| large-amount alerts | ${large.count()} |",
      s"| velocity alerts | ${velocity.count()} |", "",
      "## Rejects by reason", "", "| reason | count |", "|---|---|") ++ byReason ++
      Seq("", "## Payments and amount by category (closed windows)", "", "| category | payments | total |", "|---|---|---|") ++ topCat
    Files.createDirectories(Paths.get("results"))
    Files.write(Paths.get("results/DEMO.md"), (md.mkString("\n") + "\n").getBytes("UTF-8"))
    println(md.mkString("\n"))
    spark.stop()
  }
}
