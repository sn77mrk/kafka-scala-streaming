#!/usr/bin/env bash
# macOS: Scala tests -> producer tests -> Kafka in Docker -> publish payments -> Spark streaming job -> results/DEMO.md
#   bash run_all_mac.sh        (first run 5-10 min: sbt, Spark and the Kafka image download)
set -euo pipefail
cd "$(dirname "$0")"

for v in 17 21; do JH=$(/usr/libexec/java_home -v $v 2>/dev/null || true); [ -n "$JH" ] && break; done
[ -z "${JH:-}" ] && { echo "Java 17 or 21 is needed: brew install openjdk@17"; exit 1; }
export JAVA_HOME="$JH"
if ! command -v sbt >/dev/null; then
  command -v brew >/dev/null || { echo "Install Homebrew (https://brew.sh) or sbt (https://www.scala-sbt.org/download) first"; exit 1; }
  brew install sbt
fi

echo "==> Scala tests (sbt test)"
sbt -batch test

echo "==> Producer tests"
PY=$(command -v python3.12 || command -v python3.11 || command -v python3)
[ -d .venv ] || "$PY" -m venv .venv
source .venv/bin/activate
pip install -q --upgrade pip
pip install -q confluent-kafka pytest
python -m pytest -q tests

rm -rf results/out results/checkpoints
APP='runMain bank.streaming.StreamingApp'
if docker info >/dev/null 2>&1; then
  echo "==> Kafka (Docker) + producer"
  docker compose up -d
  trap 'docker compose down >/dev/null 2>&1 || true' EXIT
  python producer/produce.py localhost:9092 payments.v1
  echo "==> Streaming job from Kafka (run twice: the second run must not duplicate anything)"
  sbt -batch "$APP --source kafka --bootstrap localhost:9092 --topic payments.v1 --output results/out --checkpoint results/checkpoints"
  sbt -batch "$APP --source kafka --bootstrap localhost:9092 --topic payments.v1 --output results/out --checkpoint results/checkpoints"
else
  echo "==> Docker is not running: using the same messages from a file instead of Kafka (start Docker Desktop to test the real Kafka path)"
  mkdir -p results/input
  python -c "import sys; sys.path.insert(0,'producer'); from generate import generate; open('results/input/payments.jsonl','w').write('\n'.join(t for _,t in generate()[0])+'\n')"
  sbt -batch "$APP --source files --input results/input --output results/out --checkpoint results/checkpoints"
fi
sbt -batch "runMain bank.streaming.Report results/out"
echo "Done. Open results/DEMO.md"
