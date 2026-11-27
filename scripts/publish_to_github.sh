#!/usr/bin/env bash
# Run AFTER bash run_all_mac.sh. Create the repo first:  gh repo create sn77mrk/kafka-scala-streaming --public
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f results/DEMO.md ] || { echo "Run bash run_all_mac.sh first (results/DEMO.md missing)"; exit 1; }
mkdir -p .github/workflows && cp ci/github-ci.yml .github/workflows/ci.yml
[ -d .git ] || git init -q -b main
git add .
git commit -q -F - <<'MSG'
Kafka to Scala Spark Structured Streaming: card-payments pipeline with dead letters, alerts and tests

Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01WoKohZGjnRTr8S7PVXZYsJ
MSG
git remote get-url origin >/dev/null 2>&1 || git remote add origin https://github.com/sn77mrk/kafka-scala-streaming.git
git push -u origin main
