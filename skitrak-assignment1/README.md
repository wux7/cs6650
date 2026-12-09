# CS6650 Assignment 1 — SkiTrak

| Folder | What's in it |
|---|---|
| `server/` | One WAR for Tomcat 9: `POST /skiers/...` swipe ingest, `GET /health`, WebSocket `/leaderboard/{resortID}` |
| `client-part1/` | Load client: 500K swipe POSTs (warmup + main phase) + one WebSocket subscriber per resort |
| `client-part2/` | Same client + per-swipe CSV, latency stats, push-latency percentiles, throughput chart |
| `results/` | Outputs, screenshots, throughput chart |
| `DESIGN.md` | Design document (architecture, threading, Little's Law) |
| `AI_USAGE.md` | AI usage reflection |

**Best result:** 128 threads, 500,000 swipes, 0 failed, ~1,460 swipes/s main phase, 349 s total.

## How to run

Requirements: Java 11+, Maven, Python 3 + matplotlib (only for the chart).

```bash
# 1. server -> target/skitrak.war, copy into Tomcat 9 webapps/ (see server/README.md)
cd server && mvn package

# 2. Little's Law baseline (single-thread RTT)
cd ../client-part1 && mvn package
java -cp target/client-part1.jar SingleThreadTest http://<EC2-IP>:8080/skitrak 1000

# 3. part 1   args: <serverUrl> [mainThreads] [numResorts]
java -jar target/client-part1.jar http://<EC2-IP>:8080/skitrak 128 10

# 4. part 2   args: <serverUrl> [mainThreads] [numResorts] [outputDir]
cd ../client-part2 && mvn package
java -jar target/client-part2.jar http://<EC2-IP>:8080/skitrak 128 10 ../results
python3 plot_throughput.py ../results/throughput.csv ../results/throughput.png
```

Both clients print progress every 10 s and, at the end, a count of errors by type.

Note: Tomcat must have `maxKeepAliveRequests="-1"` on the 8080 connector (see `server/README.md`), otherwise connections get closed every 100 requests and the client sees failures under load.
