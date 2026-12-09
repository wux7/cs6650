import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Entry point of the Part 2 load client.
 * It runs the same load as Part 1, and also writes a per-swipe CSV, computes latency
 * statistics and push latency percentiles, and counts the throughput per 10 second
 * bucket for the chart.
 * Usage: java -jar client-part2.jar serverUrl [mainThreads] [numResorts] [outputDir]
 */
public class SkiClient {
    private static final int TOTAL_SWIPES=500_000;
    private static final int WARMUP_THREADS=32;
    private static final int WARMUP_PER_THREAD=1000;
    private static final int SEASON_ID=2026;
    private static final int DAY_ID=1;
    private static final int BUCKET_SECONDS=10;

    private static final String DEFAULT_SERVER_URL="http://localhost:8080/skitrak";
    private static final int DEFAULT_MAIN_THREADS=200;
    private static final int DEFAULT_NUM_RESORTS=10;
    private static final String DEFAULT_OUTPUT_DIR="results";
    private static final int CONNECT_TIMEOUT_SECONDS=10;
    private static final int PROGRESS_INTERVAL_MS=10_000;
    private static final int PROGRESS_INTERVAL_SECONDS=10;
    private static final double MILLIS_PER_SECOND=1000.0;
    private static final int STATUS_CREATED=201;
    private static final int P95=95;
    private static final int P99=99;

    /**
     * Runs the load test: subscribe, generate, warmup, main phase, then write the CSV files
     * and print the statistics.
     *
     * @param args server URL, number of main phase threads, number of resorts, and output folder
     * @throws Exception if the test is interrupted or a CSV file cannot be written
     */
    public static void main(String[] args) throws Exception {
        String serverUrl = args.length > 0 ? args[0] : DEFAULT_SERVER_URL;
        int mainThreads = args.length > 1 ? Integer.parseInt(args[1]) : DEFAULT_MAIN_THREADS;
        int numResorts = args.length > 2 ? Integer.parseInt(args[2]) : DEFAULT_NUM_RESORTS;
        String outDir = args.length > 3 ? args[3] : DEFAULT_OUTPUT_DIR;
        String wsUrl = serverUrl.replaceFirst("^http", "ws");
        new File(outDir).mkdirs();

        System.out.println("Server: " + serverUrl);
        System.out.println("Main phase threads: " + mainThreads + ", resorts: " + numResorts);

        //One shared HttpClient is one connection pool with keep-alive
        HttpClient httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(CONNECT_TIMEOUT_SECONDS))
                .build();

        //Subscribe path: open one WebSocket per resort
        HttpClient wsClient = HttpClient.newHttpClient();
        List<LeaderboardSubscriber> subscribers = new ArrayList<>();
        for (int resortID = 1; resortID <= numResorts; resortID++) {
            LeaderboardSubscriber subscriber = new LeaderboardSubscriber(resortID, wsUrl, wsClient);
            try {
                subscriber.connect();
            } catch (Exception e) {
                System.err.println("could not connect websocket for resort " + resortID + ", retrying in background");
                subscriber.reconnect();
            }
            subscribers.add(subscriber);
        }

        //Start the generator thread
        BlockingQueue<SwipeEvent> queue = new LinkedBlockingQueue<>();
        Thread generator = new Thread(new SwipeGenerator(queue, TOTAL_SWIPES, numResorts, SEASON_ID, DAY_ID));
        generator.start();

        AtomicInteger success = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        List<SwipeSender> senders = new ArrayList<>();

        long start = System.currentTimeMillis();
        startProgressThread(start, success, failed);

        //Warmup phase: 32 threads send 1000 swipes each
        CountDownLatch warmupLatch = new CountDownLatch(WARMUP_THREADS);
        for (int i = 0; i < WARMUP_THREADS; i++) {
            SwipeSender sender = new SwipeSender(queue, WARMUP_PER_THREAD, httpClient, serverUrl, success, failed, warmupLatch);
            senders.add(sender);
            new Thread(sender).start();
        }
        warmupLatch.await();
        long warmupEnd = System.currentTimeMillis();
        int warmupSwipes = WARMUP_THREADS * WARMUP_PER_THREAD;

        //Main phase: split the remaining swipes evenly over the threads
        int remaining = TOTAL_SWIPES - warmupSwipes;
        CountDownLatch mainLatch = new CountDownLatch(mainThreads);
        for (int i = 0; i < mainThreads; i++) {
            int numRequests = remaining / mainThreads + (i < remaining % mainThreads ? 1 : 0);
            SwipeSender sender = new SwipeSender(queue, numRequests, httpClient, serverUrl, success, failed, mainLatch);
            senders.add(sender);
            new Thread(sender).start();
        }
        mainLatch.await();
        long end = System.currentTimeMillis();

        for (LeaderboardSubscriber subscriber : subscribers) {
            subscriber.close();
        }

        double warmupSec = (warmupEnd - start) / MILLIS_PER_SECOND;
        double totalSec = (end - start) / MILLIS_PER_SECOND;
        double mainSec = (end - warmupEnd) / MILLIS_PER_SECOND;

        //Merge the records of all sender threads and write the per-swipe CSV
        List<Record> records = new ArrayList<>(TOTAL_SWIPES);
        for (SwipeSender sender : senders) {
            records.addAll(sender.getRecords());
        }
        writeCsv(records, outDir + "/swipes.csv");

        //Collect latencies, successful swipes per resort, and successful swipes per 10 second bucket
        List<Long> latencies = new ArrayList<>(records.size());
        int[] perResort = new int[numResorts + 1];
        TreeMap<Long, Integer> buckets = new TreeMap<>();
        for (Record record : records) {
            latencies.add(record.getLatency());
            if (record.getStatusCode() == STATUS_CREATED) {
                perResort[record.getResortID()]++;
                long bucket = (record.getEndTime() - start) / 1000 / BUCKET_SECONDS;
                buckets.merge(bucket, 1, Integer::sum);
            }
        }
        Collections.sort(latencies);
        writeThroughput(buckets, outDir + "/throughput.csv");

        //Output results
        System.out.println();
        System.out.println("========== INGEST ==========");
        System.out.println("Successful swipes:   " + success.get());
        System.out.println("Failed swipes:       " + failed.get());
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
                Stats.percentile(latencies, P95), Stats.percentile(latencies, P99),
                latencies.get(0), latencies.get(latencies.size() - 1));
        System.out.println("Throughput per resort (swipes/s):");
        for (int resortID = 1; resortID <= numResorts; resortID++) {
            System.out.printf("  resort %2d: %6d swipes, %.0f/s%n",
                    resortID, perResort[resortID], perResort[resortID] / totalSec);
        }

        if (!SwipeSender.getErrors().isEmpty()) {
            System.out.println("Errors by type (every failed attempt, incl. retries):");
            SwipeSender.getErrors().forEach((type, count) -> System.out.println("  " + count.get() + " x " + type));
        }

        printSubscribeResults(subscribers);

        System.out.println();
        System.out.println("CSV written to " + outDir + "/swipes.csv and " + outDir + "/throughput.csv");

        System.exit(0);
    }

    /**
     * Starts a daemon thread that prints the progress every 10 seconds,
     * so we can see when the test slows down.
     *
     * @param start   start time of the test in milliseconds
     * @param success shared counter of successful swipes
     * @param failed  shared counter of failed swipes
     */
    private static void startProgressThread(long start, AtomicInteger success, AtomicInteger failed) {
        Thread progress = new Thread(() -> {
            int last = 0;
            while (true) {
                try {
                    Thread.sleep(PROGRESS_INTERVAL_MS);
                } catch (InterruptedException e) {
                    return;
                }
                int current = success.get();
                System.out.printf("[%4ds] success=%d failed=%d  (%d/s in last 10s)%n",
                        (System.currentTimeMillis() - start) / 1000, current, failed.get(),
                        (current - last) / PROGRESS_INTERVAL_SECONDS);
                last = current;
            }
        });
        progress.setDaemon(true);
        progress.start();
    }

    /**
     * Prints the updates, connect time and reconnects of every subscriber,
     * and the push latency statistics.
     *
     * @param subscribers one subscriber per resort
     */
    private static void printSubscribeResults(List<LeaderboardSubscriber> subscribers) {
        System.out.println();
        System.out.println("========== SUBSCRIBE ==========");
        int totalUpdates = 0;
        int totalConnections = 0;
        int totalReconnects = 0;
        List<Long> pushLatencies = new ArrayList<>();
        for (LeaderboardSubscriber subscriber : subscribers) {
            System.out.printf("resort %2d: updates=%d, connect time=%d ms, reconnects=%d%n",
                    subscriber.getResortID(), subscriber.getReceived(), subscriber.getFirstConnectMs(),
                    subscriber.getReconnects());
            totalUpdates += subscriber.getReceived();
            totalConnections += subscriber.getConnections();
            totalReconnects += subscriber.getReconnects();
            pushLatencies.addAll(subscriber.getPushLatencies());
        }
        System.out.println("Total leaderboard updates delivered: " + totalUpdates);
        System.out.println("WebSocket connections: " + totalConnections + ", reconnections: " + totalReconnects);

        if (!pushLatencies.isEmpty()) {
            Collections.sort(pushLatencies);
            System.out.println("Push latency (ms, includes clock skew between machines):");
            System.out.printf("  mean=%.2f  median=%.1f  p95=%d  p99=%d%n",
                    Stats.mean(pushLatencies), Stats.median(pushLatencies),
                    Stats.percentile(pushLatencies, P95), Stats.percentile(pushLatencies, P99));
        }
    }

    /**
     * Writes one row per request attempt to the per-swipe CSV file.
     *
     * @param records every request attempt
     * @param path    path of the CSV file
     * @throws IOException if the file cannot be written
     */
    private static void writeCsv(List<Record> records, String path) throws IOException {
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(path))) {
            writer.write("timestamp,requestType,latency,statusCode,resortID\n");
            for (Record record : records) {
                writer.write(record.getStartTime() + ",SWIPE," + record.getLatency() + ","
                        + record.getStatusCode() + "," + record.getResortID() + "\n");
            }
        }
    }

    /**
     * Writes the throughput of every 10 second bucket to a CSV file for the chart.
     *
     * @param buckets map from bucket number to successful swipes in that bucket
     * @param path    path of the CSV file
     * @throws IOException if the file cannot be written
     */
    private static void writeThroughput(TreeMap<Long, Integer> buckets, String path) throws IOException {
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(path))) {
            writer.write("secondsFromStart,swipesPerSecond\n");
            for (Map.Entry<Long, Integer> entry : buckets.entrySet()) {
                writer.write(entry.getKey() * BUCKET_SECONDS + "," + (double) entry.getValue() / BUCKET_SECONDS + "\n");
            }
        }
    }
}
