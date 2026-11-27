package bank.streaming

import java.nio.file.{Files, Path}
import org.scalatest.funsuite.AnyFunSuite
import TestSupport._

/** The full app on a folder of files (no Kafka broker): watermark, deduplication, dead letters, restart from a checkpoint. */
class StreamingE2ESpec extends AnyFunSuite {

  private def write(dir: Path, name: String, lines: Seq[String]): Unit =
    Files.write(dir.resolve(name), (lines.mkString("\n") + "\n").getBytes("UTF-8"))

  private def runOnce(in: Path, out: Path, ck: Path): Unit = {
    val cfg = StreamingApp.Config(source = "files", input = in.toString, output = out.toString, checkpoint = ck.toString)
    StreamingApp.start(spark, cfg).foreach(_.awaitTermination())
  }

  private def count(out: Path, name: String): Long = {
    val p = out.resolve(name)
    if (!Files.exists(p)) 0L else spark.read.parquet(p.toString).count()
  }

  test("end to end: dedupe, dead letters, alerts, windows closed by the watermark, restart without duplicates") {
    val in = tempDir("in-"); val out = tempDir("out-"); val ck = tempDir("ck-")
    val burst = (0 until 5).map(i => msg(s"B$i", "A1", "10", f"2026-11-26T10:00:${i * 8}%02dZ"))
    write(in, "batch1.jsonl", burst ++ Seq(
      msg("BIG1", "A2", "6000", "2026-11-26T10:01:00Z"),
      msg("DUP", "A3", "20", "2026-11-26T10:02:00Z"), msg("DUP", "A3", "20", "2026-11-26T10:02:00Z"),
      msg("G1", "A4", "15", "2026-11-26T10:07:00Z"),
      "not json at all", msg("BAD", "A5", "abc", "2026-11-26T10:03:00Z"),
      msg("LATE-ADVANCE", "A6", "1", "2026-11-26T10:40:00Z"))) // moves the watermark to 10:30

    runOnce(in, out, ck)
    assert(count(out, "rejects") == 2L)
    assert(count(out, "alerts_large_amount") == 1L)

    // restart with no new input: nothing may be written twice
    val before = Map("rejects" -> count(out, "rejects"), "large" -> count(out, "alerts_large_amount"))
    runOnce(in, out, ck)
    assert(count(out, "rejects") == before("rejects"))
    assert(count(out, "alerts_large_amount") == before("large"))

    // new file: only the new data is processed
    write(in, "batch2.jsonl", Seq(msg("BIG2", "A7", "7500", "2026-11-26T10:41:00Z"), "still not json",
      msg("LATE-ADVANCE-2", "A8", "1", "2026-11-26T11:30:00Z")))
    runOnce(in, out, ck)
    runOnce(in, out, ck)
    assert(count(out, "rejects") == 3L)
    assert(count(out, "alerts_large_amount") == 2L)

    val metrics = spark.read.parquet(out.resolve("metrics").toString)
    val grocery = metrics.filter("merchant_category = 'grocery'")
    val total = grocery.agg(org.apache.spark.sql.functions.sum("payments")).first().getLong(0)
    // closed windows: B0-B4 (5) + BIG1 (1) + DUP once (1) + G1 (1) + LATE-ADVANCE (1) + BIG2 (1) = 10, never 11 (the duplicate)
    assert(total == 10L, s"payments counted in closed windows: $total (11 would mean the duplicate was counted)")
    val velocity = spark.read.parquet(out.resolve("alerts_velocity").toString)
    assert(velocity.filter("account_id = 'A1' and payments = 5").count() == 1L)
  }
}
