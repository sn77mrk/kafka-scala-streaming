# kafka-scala-streaming

Card-payments stream for a banking domain: **Kafka** → **Scala** Spark Structured Streaming → Parquet. Bad messages go to a dead-letter output with a reason, duplicates are dropped, and two fraud-style rules raise alerts.

```
producer (Python) ─► Kafka topic payments.v1 ─► Spark Structured Streaming (Scala)
                                                    ├─ metrics               5-minute windows per category and currency
                                                    ├─ rejects               dead letters: original message + reason
                                                    ├─ alerts_large_amount   a single payment >= 5000
                                                    └─ alerts_velocity       5+ payments from one account within 1 minute
```

## Behaviour worth knowing

- **Reject reasons** (first rule broken wins): `malformed_json`, `missing_key_field`, `bad_amount`, `bad_timestamp`, `unsupported_currency`. Everything is read as text and parsed with `try_*` functions, because Spark 4 runs in ANSI mode and one bad value must not stop the job.
- **Duplicates:** Kafka delivers at least once, so `dropDuplicatesWithinWatermark("payment_id")` keeps the first copy (10-minute watermark).
- **Windows are emitted when the watermark passes them** (append mode). The window that is still open at the end of the input is not written yet; this is normal streaming behaviour, and the tests assert it.
- **Restart safety:** each output has its own checkpoint; running the job again without new data writes nothing twice (tested).
- The same `Transforms` code is tested on batch DataFrames and run end to end as a stream.

## What is tested and how

| Part | How | Status |
|---|---|---|
| Parsing, reject reasons, rules, windows (`TransformsSpec`, 6 tests) | ScalaTest on local Spark with hand-written messages and exact expected values | tested |
| Whole app as a stream (`StreamingE2ESpec`) | runs `StreamingApp` on a folder of files: dedupe, dead letters, alerts, watermark, restart without duplicates, new file picked up | tested |
| Message generator (`tests/test_generate.py`) | deterministic, seeded defects with known counts | tested |
| Same 2,011 generated messages through the app | 45 rejects (20 malformed, 15 bad amount, 10 bad currency), 3 large-amount alerts, 1 velocity alert, 10 duplicates dropped; matches what the generator seeded | checked on a file source |
| **Real Kafka broker** (`docker-compose.yml`, `producer/produce.py`, `--source kafka`) | `bash run_all_mac.sh` starts Kafka in Docker, publishes, runs the job twice | see `results/DEMO.md` (written by that run) |

Not covered: multiple brokers, consumer lag and alerting, schema registry / Avro, exactly-once end to end (the file sink plus checkpoints gives restart safety, not a transactional guarantee), cloud deployment.

## Run

```bash
bash run_all_mac.sh     # sbt tests + producer tests + Kafka in Docker + the job + results/DEMO.md
```
Needs Java 17 or 21; installs sbt with Homebrew if missing; uses Docker Desktop if it is running (otherwise it feeds the same messages from a file and says so).

Manual run against a broker: `sbt "runMain bank.streaming.StreamingApp --source kafka --bootstrap localhost:9092 --topic payments.v1 --output results/out --checkpoint results/checkpoints"`, and `--trigger 10s` to keep it running continuously instead of `availableNow`.
