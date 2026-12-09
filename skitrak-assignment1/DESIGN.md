# CS6650 A1 Design Document — SkiTrak

## 1. Architecture

```
Client (my laptop)                                   Server (EC2 t2.micro, us-west-2, Tomcat 9)

SwipeGenerator (1 thread)
      |
      v
LinkedBlockingQueue
      |
      v
SwipeSender threads  --- HTTP POST (keep-alive) --->  SkierServlet   /skiers/...   201 / 400
(shared HttpClient)                                    HealthServlet  /health

LeaderboardSubscriber x10  <--- WebSocket push -----  LeaderboardEndpoint  /leaderboard/{resortID}
                                  every 500 ms
```

- Swipes use HTTP POST because each swipe needs an ack (request/response).
- Leaderboard uses WebSocket because the server pushes updates. Polling would waste requests.
- All three endpoints are in one WAR on one Tomcat.

## 2. Major classes

Server:
- `SkierServlet` – parses the URL and JSON body (Gson), validates, returns 201 or 400.
- `LiftRide` – request body model.
- `HealthServlet` – returns `{"status":"UP"}`.
- `LeaderboardEndpoint` – keeps `resortID -> Set<Session>`, pushes a random top-5 with `serverTimestamp` every 500 ms, removes sessions in `@OnClose` / `@OnError`.

Client:
- `SkiClient` – main. Starts subscribers, generator, warmup and main threads, prints results.
- `SwipeEvent` – one swipe (builds the URL and body).
- `SwipeGenerator` – producer thread.
- `SwipeSender` – consumer thread, sends a fixed number of swipes with retry.
- `LeaderboardSubscriber` – one WebSocket connection, counts updates and push latency, reconnects.
- `Record`, `Stats` (part 2 only) – CSV row and percentile helpers.
- `SingleThreadTest` – measures single-thread RTT for Little's Law.

## 3. Threading model

- **Generator:** 1 thread puts all 500K swipes into an unbounded `LinkedBlockingQueue`. Creating a swipe takes microseconds and sending takes milliseconds, so the queue is always ahead and senders never wait for it.
- **Warmup:** 32 threads × 1000 swipes. A `CountDownLatch` waits for all 32, and the warmup time is printed separately.
- **Main phase:** the remaining 468K swipes are split evenly across N threads (I used N = 128). Another `CountDownLatch` waits for them.
- **Retry:** up to 5 retries with backoff (50, 100, 200, 400, 800 ms). After that the swipe counts as failed.
- **Counters:** `AtomicInteger` for success and failed. In part 2 each thread keeps its own list of records (no locking), and they are merged at the end.
- **HTTP pool:** all senders share one `HttpClient` (HTTP/1.1 keep-alive), so each thread reuses its connection instead of opening a new one per request.

## 4. WebSocket connection management

- One subscriber per resort (10 connections), opened before the ingest run and closed after it.
- Uses the JDK's built-in `java.net.http.WebSocket`, so no extra library.
- Messages can arrive in parts, so text is buffered until the last part.
- On `onClose` / `onError` during the run, a background thread retries every 1 s until it reconnects. An `AtomicBoolean` makes sure only one reconnect runs at a time.
- Connection time = time for the handshake.

## 5. Little's Law

λ = L / W, where L = number of threads (each thread has one request in flight) and W = round-trip time.

Single-thread test (1000 requests): **W = 20.65 ms**, so one thread ≈ 48 req/s. The first request took 72 ms because it includes the TCP handshake. With keep-alive this cost is paid only once per connection.

| Threads | Predicted | Measured (500K, 0 failed) | W = L / λ |
|---|---|---|---|
| 1 | 48/s | 48/s | 20.7 ms |
| 32 | 1550/s | 1188/s | 27 ms |
| 64 | 3099/s | 1400/s | 46 ms |
| 128 | 6198/s | 1461/s | 87 ms |

Best result: 128 threads, about 1460 swipes/s, 349 s total.

**Why measured < predicted:** the prediction assumes W stays at 20.65 ms, but W goes up as I add threads. Little's Law itself still holds: in the 128-thread run the mean latency was 81 ms, and 1461 × 0.081 ≈ 119 requests in flight, close to 128. After ~64 threads, more threads only make requests wait longer and throughput stays around 1450/s.

The bottleneck is **not the server CPU**. CloudWatch showed only about 15–25% CPU during the runs, and CPU credits were not used up. So the requests are probably queuing on the network path (my home internet, where all connections share one uplink) or in the client (Java's `HttpClient` uses one selector thread for all connections). I didn't test which one it is. Running the client on an EC2 instance in the same region would show this.

**Problem I hit:** my first runs had thousands of failed swipes and stretches of 0 swipes/s. I added progress output and an error count to the client, and `netstat` showed connections stuck in `SYN_SENT`. Tomcat closes a keep-alive connection after 100 requests by default, so the client kept opening new connections, and some of them got dropped. I set `maxKeepAliveRequests="-1"` in Tomcat's `server.xml`. After that, every run had 0 failures.

## 6. Push latency

Push latency = receive time − `serverTimestamp`. Result: mean −45 ms, median −48 ms, p95 −35 ms, p99 −34 ms (6997 updates, 0 reconnects). It is negative because my laptop clock is about 50 ms behind the EC2 clock, so the absolute number is mostly clock skew. The spread is small (p99 − median ≈ 14 ms), so the pushes arrive with a steady delay.
