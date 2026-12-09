# Client Part 2 — performance analysis

The load test client for A2. It sends the swipes, opens one WebSocket per resort, and measures the results.

```bash
mvn package
java -jar target/client-part2.jar http://<EC2-IP>:8080/skitrak 128 10 ../results
python3 plot_throughput.py ../results/throughput.csv ../results/throughput.png   # needs matplotlib
```

What it records:
- Each `SwipeSender` keeps its own `List<Record>` (start time, end time, status, resortID) so there's no lock while sending. Lists are merged after all threads finish. Retries are recorded as separate rows.
- `results/swipes.csv`: `timestamp,requestType,latency,statusCode,resortID`
- `results/throughput.csv`: successful swipes per second in 10-second buckets
- Prints ingest mean / median / p95 / p99 / min / max, throughput per resort, and push-latency mean / median / p95 / p99.

Push latency = client receive time − `serverTimestamp`. The two clocks are on different machines, so this includes clock skew (both sides use NTP, so it should be small, but it can even go slightly negative).
