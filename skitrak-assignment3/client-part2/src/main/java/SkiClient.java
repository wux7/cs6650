import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Part 2 client = part 1 + per-swipe CSV, latency stats, push-latency percentiles,
 * and throughput per 10s bucket (for the chart).
 * usage: java -jar client-part2.jar <serverUrl> [mainThreads] [numResorts] [outputDir]
 *
 * A3: with -Drabbit=http://<rabbit-host>:15672 (and RABBIT_USER / RABBIT_PASS in the environment),
 * after the test it waits until every resort queue is empty (all swipes saved), then calls
 * GET /metrics, prints the result and writes it to outputDir/metrics.json.
 */
public class SkiClient {

    static final int TOTAL_SWIPES = Integer.getInteger("total", 500_000);
    static final int WARMUP_THREADS = 32;
    static final int WARMUP_PER_THREAD = 1000;
    static final int SEASON_ID = 2026;
    static final int DAY_ID = 1;
    static final int BUCKET_SECONDS = 10;

    public static void main(String[] args) throws Exception {
        String serverUrl = args.length > 0 ? args[0] : "http://localhost:8080/skitrak";
        int mainThreads = args.length > 1 ? Integer.parseInt(args[1]) : 200;
        int numResorts = args.length > 2 ? Integer.parseInt(args[2]) : 10;
        String outDir = args.length > 3 ? args[3] : "results";
        String wsUrl = serverUrl.replaceFirst("^http", "ws");
        new File(outDir).mkdirs();

        System.out.println("Server: " + serverUrl);
        System.out.println("Main phase threads: " + mainThreads + ", resorts: " + numResorts);

        HttpClient httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10))
                .build();

        // ---- subscribe path ----
        HttpClient wsClient = HttpClient.newHttpClient();
        List<LeaderboardSubscriber> subscribers = new ArrayList<>();
        for (int r = 1; r <= numResorts; r++) {
            LeaderboardSubscriber sub = new LeaderboardSubscriber(r, wsUrl, wsClient);
            try {
                sub.connect();
            } catch (Exception e) {
                System.err.println("could not connect websocket for resort " + r + ", retrying in background");
                sub.reconnect();
            }
            subscribers.add(sub);
        }

        // ---- generator ----
        BlockingQueue<SwipeEvent> queue = new LinkedBlockingQueue<>();
        Thread generator = new Thread(new SwipeGenerator(queue, TOTAL_SWIPES, numResorts, SEASON_ID, DAY_ID));
        generator.start();

        AtomicInteger success = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        List<SwipeSender> senders = new ArrayList<>();

        long start = System.currentTimeMillis();

        // print progress every 10s so we can see when it slows down
        Thread progress = new Thread(() -> {
            int last = 0;
            while (true) {
                try { Thread.sleep(10_000); } catch (InterruptedException e) { return; }
                int s = success.get();
                System.out.printf("[%4ds] success=%d failed=%d retries=%d  (%d/s in last 10s)%n",
                        (System.currentTimeMillis() - start) / 1000, s, failed.get(), SwipeSender.RETRIES.get(), (s - last) / 10);
                last = s;
            }
        });
        progress.setDaemon(true);
        progress.start();

        // ---- warmup ----
        CountDownLatch warmupLatch = new CountDownLatch(WARMUP_THREADS);
        for (int i = 0; i < WARMUP_THREADS; i++) {
            SwipeSender s = new SwipeSender(queue, WARMUP_PER_THREAD, httpClient, serverUrl, success, failed, warmupLatch);
            senders.add(s);
            new Thread(s).start();
        }
        warmupLatch.await();
        long warmupEnd = System.currentTimeMillis();
        int warmupSwipes = WARMUP_THREADS * WARMUP_PER_THREAD;

        // ---- main phase ----
        int remaining = TOTAL_SWIPES - warmupSwipes;
        CountDownLatch mainLatch = new CountDownLatch(mainThreads);
        for (int i = 0; i < mainThreads; i++) {
            int n = remaining / mainThreads + (i < remaining % mainThreads ? 1 : 0);
            SwipeSender s = new SwipeSender(queue, n, httpClient, serverUrl, success, failed, mainLatch);
            senders.add(s);
            new Thread(s).start();
        }
        mainLatch.await();
        long end = System.currentTimeMillis();

        for (LeaderboardSubscriber s : subscribers) s.close();

        double warmupSec = (warmupEnd - start) / 1000.0;
        double totalSec = (end - start) / 1000.0;
        double mainSec = (end - warmupEnd) / 1000.0;

        // ---- merge records ----
        List<Record> records = new ArrayList<>(TOTAL_SWIPES);
        for (SwipeSender s : senders) records.addAll(s.records);

        writeCsv(records, outDir + "/swipes.csv");

        List<Long> latencies = new ArrayList<>(records.size());
        int[] perResort = new int[numResorts + 1];
        TreeMap<Long, Integer> buckets = new TreeMap<>();
        for (Record r : records) {
            latencies.add(r.latency());
            if (r.statusCode == 201) {
                perResort[r.resortID]++;
                long bucket = (r.endTime - start) / 1000 / BUCKET_SECONDS;
                buckets.merge(bucket, 1, Integer::sum);
            }
        }
        Collections.sort(latencies);
        writeThroughput(buckets, outDir + "/throughput.csv");

        // ---- print ----
        System.out.println();
        System.out.println("========== INGEST ==========");
        System.out.println("Successful swipes:   " + success.get());
        System.out.println("Failed swipes:       " + failed.get());
        System.out.println("Retries:             " + SwipeSender.RETRIES.get());
        System.out.println("Total requests (incl. retries): " + records.size());
        System.out.printf("Warmup time:         %.2f s (%d swipes, %.0f swipes/s)%n",
                warmupSec, warmupSwipes, warmupSwipes / warmupSec);
        System.out.printf("Main phase time:     %.2f s (%d threads, %.0f swipes/s)%n",
                mainSec, mainThreads, remaining / mainSec);
        System.out.printf("Total wall time:     %.2f s%n", totalSec);
        System.out.printf("Overall throughput:  %.0f swipes/s%n", success.get() / totalSec);
        System.out.println();
        System.out.println("Ingest latency (ms):");
        System.out.printf("  mean=%.2f  median=%.1f  p95=%d  p99=%d  min=%d  max=%d%n",
                Stats.mean(latencies), Stats.median(latencies),
                Stats.percentile(latencies, 95), Stats.percentile(latencies, 99),
                latencies.get(0), latencies.get(latencies.size() - 1));
        System.out.println("Throughput per resort (swipes/s):");
        for (int r = 1; r <= numResorts; r++) {
            System.out.printf("  resort %2d: %6d swipes, %.0f/s%n", r, perResort[r], perResort[r] / totalSec);
        }

        if (!SwipeSender.ERRORS.isEmpty()) {
            System.out.println("Errors by type (every failed attempt, incl. retries):");
            SwipeSender.ERRORS.forEach((k, v) -> System.out.println("  " + v.get() + " x " + k));
        }

        System.out.println();
        System.out.println("========== SUBSCRIBE ==========");
        int totalUpdates = 0, totalConn = 0, totalReconn = 0;
        List<Long> push = new ArrayList<>();
        for (LeaderboardSubscriber s : subscribers) {
            System.out.printf("resort %2d: updates=%d, connect time=%d ms, reconnects=%d%n",
                    s.getResortID(), s.received.get(), s.firstConnectMs, s.reconnects.get());
            totalUpdates += s.received.get();
            totalConn += s.connections.get();
            totalReconn += s.reconnects.get();
            push.addAll(s.pushLatencies);
        }
        System.out.println("Total leaderboard updates delivered: " + totalUpdates);
        System.out.println("WebSocket connections: " + totalConn + ", reconnections: " + totalReconn);
        if (!push.isEmpty()) {
            Collections.sort(push);
            System.out.println("Push latency (ms, includes clock skew between machines):");
            System.out.printf("  mean=%.2f  median=%.1f  p95=%d  p99=%d%n",
                    Stats.mean(push), Stats.median(push),
                    Stats.percentile(push, 95), Stats.percentile(push, 99));
        }
        System.out.println();
        System.out.println("CSV written to " + outDir + "/swipes.csv and " + outDir + "/throughput.csv");

        // ---- metrics (A3) ----
        String rabbit = System.getProperty("rabbit");
        if (rabbit == null) {
            System.out.println("No -Drabbit=http://<rabbit-host>:15672 given: skipping the /metrics call.");
        } else {
            System.out.println();
            System.out.println("========== METRICS ==========");
            MetricsCall metrics = new MetricsCall();
            boolean saved = metrics.waitForEmptyQueues(rabbit,
                    System.getenv().getOrDefault("RABBIT_USER", "skitrak"),
                    System.getenv().getOrDefault("RABBIT_PASS", ""), numResorts);
            if (!saved) {
                System.out.println("WARNING: queues not empty after " + MetricsCall.GIVE_UP_AFTER.toMinutes()
                        + " minutes; the metrics below may be missing some swipes.");
            }
            String json = metrics.fetchMetrics(serverUrl);
            if (json != null) {
                System.out.println(MetricsCall.pretty(json));
                try (FileWriter w = new FileWriter(outDir + "/metrics.json")) {
                    w.write(json);
                }
                System.out.println("Metrics written to " + outDir + "/metrics.json");
            }
        }

        System.exit(0);
    }

    static void writeCsv(List<Record> records, String path) throws IOException {
        try (BufferedWriter w = new BufferedWriter(new FileWriter(path))) {
            w.write("timestamp,requestType,latency,statusCode,resortID\n");
            for (Record r : records) {
                w.write(r.startTime + ",SWIPE," + r.latency() + "," + r.statusCode + "," + r.resortID + "\n");
            }
        }
    }

    static void writeThroughput(TreeMap<Long, Integer> buckets, String path) throws IOException {
        try (BufferedWriter w = new BufferedWriter(new FileWriter(path))) {
            w.write("secondsFromStart,swipesPerSecond\n");
            for (var e : buckets.entrySet()) {
                w.write(e.getKey() * BUCKET_SECONDS + "," + (double) e.getValue() / BUCKET_SECONDS + "\n");
            }
        }
    }
}
