#!/usr/bin/env bash
# Runs the same load test once per batch-size config in batch-size/*.env.
# Run from your laptop (or the client instance) in this folder:
#
#   CONSUMER_HOST=<consumer-ip> DB_HOST=<db-ip> SSH_KEY=~/key.pem \
#   ALB_URL=http://<alb-dns>/skitrak RABBIT_URL=http://<rabbit-ip>:15672 \
#   RABBIT_USER=skitrak RABBIT_PASS='...' bash run-batch-tests.sh
#
# Optional: TOTAL (swipes per run, default 500000), THREADS (default 128), CONFIGS (default: all 5).
#
# For each config it:
#   1. empties the swipes table (TRUNCATE: every run starts from the same table size)
#   2. sets BATCH_SIZE and FLUSH_INTERVAL_MS in /etc/skitrak/consumer.env and restarts the consumer
#   3. runs client-part2, which waits for empty queues and then calls /metrics
#   4. saves the client output and the consumer log to results/batch-N/
# Start queue_monitor.py and db_monitor.py yourself before running this, to get queue depth and DB CPU.
set -euo pipefail

: "${CONSUMER_HOST:?set CONSUMER_HOST}" "${DB_HOST:?set DB_HOST}" "${SSH_KEY:?set SSH_KEY}"
: "${ALB_URL:?set ALB_URL}" "${RABBIT_URL:?set RABBIT_URL}" "${RABBIT_PASS:?set RABBIT_PASS}"
export RABBIT_USER="${RABBIT_USER:-skitrak}" RABBIT_PASS
TOTAL="${TOTAL:-500000}"
THREADS="${THREADS:-128}"
CONFIGS="${CONFIGS:-100 500 1000 5000 500f100}"
HERE="$(cd "$(dirname "$0")" && pwd)"
CLIENT="$HERE/../client-part2/target/client-part2.jar"
SSH=(ssh -i "$SSH_KEY" -o StrictHostKeyChecking=accept-new)

[ -f "$CLIENT" ] || { echo "build the client first: (cd ../client-part2 && mvn package)" >&2; exit 1; }

for b in $CONFIGS; do
  config="$HERE/batch-size/batch-$b.env"
  out="$HERE/results/batch-$b"
  mkdir -p "$out"
  echo "=== BATCH_SIZE=$b ==="

  # 1. same starting point for every run
  "${SSH[@]}" "ec2-user@$DB_HOST" "sudo -u postgres psql -q -d skitrak -c 'TRUNCATE swipes'"

  # 2. new config; PREFETCH is removed so it follows the batch size (2 x BATCH_SIZE)
  "${SSH[@]}" "ec2-user@$CONSUMER_HOST" "sudo sed -i '/^BATCH_SIZE=/d;/^FLUSH_INTERVAL_MS=/d;/^PREFETCH=/d' /etc/skitrak/consumer.env \
    && sudo tee -a /etc/skitrak/consumer.env > /dev/null && sudo systemctl restart skitrak-consumer" < "$config"
  "${SSH[@]}" "ec2-user@$CONSUMER_HOST" \
    'for i in $(seq 60); do curl -sf localhost:8081/health > /dev/null && exit 0; sleep 2; done; echo "consumer not healthy" >&2; exit 1'
  started="$(date -u '+%Y-%m-%d %H:%M:%S')"
  cp "$config" "$out/config.env"

  # 3. the load test
  java -Dtotal="$TOTAL" -Drabbit="$RABBIT_URL" -jar "$CLIENT" "$ALB_URL" "$THREADS" 10 "$out" 2>&1 | tee "$out/client.log"

  # 4. consumer log for this run (the 10 s lines have write p50/p95/p99, dbRows, dbBatches, dbPool)
  "${SSH[@]}" "ec2-user@$CONSUMER_HOST" "sudo journalctl -u skitrak-consumer --since '$started UTC' --no-pager -o cat" \
    > "$out/consumer.log"
done

echo
echo "=== last consumer log line of each run ==="
for b in $CONFIGS; do
  echo "batch $b: $(grep 'write p50' "$HERE/results/batch-$b/consumer.log" | tail -1)"
done
