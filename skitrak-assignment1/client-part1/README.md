# Client Part 1 — load generation

```bash
mvn package
java -jar target/client-part1.jar http://<EC2-IP>:8080/skitrak [mainThreads=128] [numResorts=10]
```

What it does:
1. Opens one WebSocket subscriber per resort (`/leaderboard/1..10`).
2. Starts 1 generator thread that puts all 500,000 random swipes into a `LinkedBlockingQueue`.
3. Warmup: 32 threads × 1,000 POSTs, timed on its own.
4. Main phase: the remaining 468,000 split evenly across `mainThreads` threads.
5. Prints progress every 10 s, then successes/failures, error types,, warmup and total time, throughput, WebSocket updates/connect time/reconnects.

Little's Law baseline (send 1000 swipes from one thread, prints avg RTT and predictions):

```bash
java -cp target/client-part1.jar SingleThreadTest http://<EC2-IP>:8080/skitrak 1000
```

Classes: `SkiClient` (main), `SwipeEvent`, `SwipeGenerator`, `SwipeSender`, `LeaderboardSubscriber`, `SingleThreadTest`.
