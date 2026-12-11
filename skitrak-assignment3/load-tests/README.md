# Load tests

## Batch-size experiment

`batch-size/batch-{100,500,1000,5000,500f100}.env` hold the only consumer settings that change between runs.
`batch-5000` uses a 1000 ms flush and `batch-500f100` a 100 ms flush. The others use `FLUSH_INTERVAL_MS=2000`: at ~6000 swipes/s each of the 10 writers gets ~600 swipes/s, so with
the 500 ms default the timer would fire after ~300 swipes, and batches of 500 and 1000 would never fill.
`PREFETCH` follows the batch size (2 x `BATCH_SIZE`).

```bash
cd load-tests
CONSUMER_HOST=<consumer-ip> DB_HOST=<db-ip> SSH_KEY=~/key.pem \
ALB_URL=http://<alb-dns>/skitrak RABBIT_URL=http://<rabbit-ip>:15672 \
RABBIT_USER=skitrak RABBIT_PASS='...' bash run-batch-tests.sh
```

Each run **empties the swipes table first** (`TRUNCATE`), so every run starts from the same table size.
Run one batch size with `CONFIGS=100`; change the load with `TOTAL` (default 500000) and `THREADS` (128).

Start the monitors before, on their own instances, and stop them after:

```bash
python3 monitoring/queue_monitor.py <rabbit-host> 5 load-tests/results/queue_metrics.csv
python3 db_monitor.py 5 db_metrics.csv     # on the database instance
```

Results, per run in `results/batch-N/`:
- `client.log`: throughput and latency, then the `/metrics` output
- `consumer.log`: the 10 s lines with `write p50/p95/p99`, `dbRows`, `dbBatches` and `dbPool`.
  The real batch size is `dbRows / dbBatches`.
- `config.env`, `swipes.csv`, `throughput.csv`, `metrics.json`
