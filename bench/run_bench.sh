#!/usr/bin/env bash
# Local-only benchmark for the smart city pipeline. Never touches AWS: Spark writes to ./out on disk.
# Starts ZooKeeper + Kafka from the repo's docker-compose.yml; producer and Spark run in throwaway containers.
set -euo pipefail
REPO="${REPO:-$(cd "$(dirname "$0")/.." && pwd)}"
BENCH="$(cd "$(dirname "$0")" && pwd)"
RES="$BENCH/results"; mkdir -p "$RES" "$BENCH/ivy"; rm -rf "$BENCH/out"
TP_TICKS="${TP_TICKS:-40000}"      # 40,000 ticks x 5 topics = 200,000 events
ASW_TICKS="${ASW_TICKS:-5000}"     # 25,000 events
REC_TICKS="${REC_TICKS:-1200}"     # 6,000 events streamed over ~1-2 min
KILLS="${KILLS:-2}"                # hard crashes of the Spark job during the recovery test
RUN_ID="$(date +%s)"               # fresh topic names each run

cd "$REPO"
docker compose up -d zookeeper broker
echo "waiting for Kafka broker to be healthy..."
until [ "$(docker inspect -f '{{.State.Health.Status}}' broker)" = healthy ]; do sleep 3; done
NET=$(docker inspect broker -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}')
{ docker info --format 'docker_cpus={{.NCPU}} docker_mem_bytes={{.MemTotal}} arch={{.Architecture}}';
  docker image inspect confluentinc/cp-server:7.4.0 --format 'kafka_image_arch={{.Architecture}}'; } > "$RES/env.txt"

docker build -q -t bench-producer - >/dev/null <<'EOF'
FROM python:3.10-slim
RUN pip install --no-cache-dir confluent-kafka==2.3.0 simplejson==3.19.2
EOF

producer() { docker run --rm --network "$NET" -e PYTHONDONTWRITEBYTECODE=1 \
  -v "$REPO/jobs:/jobs:ro" -v "$BENCH:/bench" bench-producer \
  python /bench/producer_bench.py --bootstrap broker:29092 "$@"; }
spark() { local name=$1; shift; docker run --rm --name "$name" --user root --network "$NET" \
  -v "$BENCH:/bench" apache/spark:3.5.8 /opt/spark/bin/spark-submit --master 'local[4]' \
  --conf spark.jars.ivy=/bench/ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /bench/spark_bench.py --bootstrap broker:29092 "$@"; }

echo "== 1. producer as written (flush after every message, no sleep)"
producer --mode as_written --prefix "asw$RUN_ID" --ticks "$ASW_TICKS" | tee "$RES/producer_as_written.json"

echo "== 2. producer batched (single flush at end)"
producer --mode batched --prefix "tp$RUN_ID" --ticks "$TP_TICKS" | tee "$RES/producer_batched.json"

echo "== 3. Spark drains the $((TP_TICKS*5))-event backlog"
spark spark-tp --mode throughput --prefix "tp$RUN_ID" --out /bench/out/tp --expected $((TP_TICKS*5)) \
  > "$RES/spark_throughput.log" 2>&1
grep '^RESULT' "$RES/spark_throughput.log" | tee "$RES/spark_throughput.json"

echo "== 4. crash/restart test: $KILLS hard kills of Spark while events stream in"
EXPECTED=$((REC_TICKS*5 + 5))   # + 5 late events
( producer --mode as_written --prefix "rec$RUN_ID" --ticks "$REC_TICKS" --sleep 0.05 > "$RES/producer_rec.json"
  sleep 5; producer --mode late --prefix "rec$RUN_ID" > "$RES/producer_late.json" ) &
PROD_PID=$!
sleep 8
for i in $(seq 0 "$KILLS"); do
  LOG="$RES/spark_rec_$i.log"
  spark spark-rec --mode run --prefix "rec$RUN_ID" --out /bench/out/rec --expected "$EXPECTED" > "$LOG" 2>&1 &
  SP=$!
  if [ "$i" -lt "$KILLS" ]; then
    until [ "$(grep -c "^BATCH" "$LOG" || true)" -ge 3 ] || ! kill -0 "$SP" 2>/dev/null; do sleep 1; done
    sleep 2
    echo "   kill #$((i+1)) (docker kill = SIGKILL, no graceful shutdown)"
    docker kill spark-rec >/dev/null 2>&1 || true; wait "$SP" || true
  else
    wait "$SP"
  fi
done
wait "$PROD_PID"
spark spark-verify --mode verify --prefix "rec$RUN_ID" --out /bench/out/rec --expected "$EXPECTED" \
  > "$RES/spark_verify.log" 2>&1
grep '^RESULT' "$RES/spark_verify.log" | tee "$RES/recovery.json"
echo "done. results in $RES. Stop Kafka with: (cd $REPO && docker compose stop zookeeper broker)"
