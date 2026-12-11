# Client Part 2 — performance analysis

The load test client for A2. It sends the swipes, opens one WebSocket per resort, and measures the results.

```bash
mvn package
java -jar target/client-part2.jar http://<EC2-IP>:8080/skitrak 128 10 ../results
```

A3 metrics: add `-Drabbit=http://<rabbit-host>:15672` (RabbitMQ management API) and set `RABBIT_USER` / `RABBIT_PASS`.
After the test the client waits until every `resort.N` queue is empty (ready + unacked = 0 on two polls 5 s apart).
The consumer acks only after the DB commit, so that means every swipe is saved. It gives up after 10 minutes with a warning.
Then it calls `GET /metrics`, prints the result and writes `metrics.json`:

```bash
RABBIT_USER=skitrak RABBIT_PASS='...' java -Dtotal=500000 -Drabbit=http://<rabbit-ip>:15672 \
  -jar target/client-part2.jar http://<alb-dns>/skitrak 128 10 ../results
```

What it records:
- Each `SwipeSender` keeps its own `List<Record>` (start time, end time, status, resortID) so there's no lock while sending. Lists are merged after all threads finish. Retries are recorded as separate rows.
- `results/swipes.csv`: `timestamp,requestType,latency,statusCode,resortID`
- `results/throughput.csv`: successful swipes per second in 10-second buckets
- Prints ingest mean / median / p95 / p99 / min / max, throughput per resort, and push-latency mean / median / p95 / p99.

Push latency = client receive time − `serverTimestamp`. The two clocks are on different machines, so this includes clock skew (both sides use NTP, so it should be small, but it can even go slightly negative).
