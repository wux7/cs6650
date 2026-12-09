import java.net.http.HttpClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Entry point of the Part 1 load client.
 * Opens one WebSocket per resort, sends 500,000 swipes with a warmup phase and a main phase,
 * and prints the results.
 * Usage: java -jar client-part1.jar serverUrl [mainThreads] [numResorts]
 * For example: java -jar client-part1.jar http://54.1.2.3:8080/skitrak 128 10
 */
public class SkiClient {
    private static final int TOTAL_SWIPES=500_000;
    private static final int WARMUP_THREADS=32;
    private static final int WARMUP_PER_THREAD=1000;
    private static final int SEASON_ID=2026;
    private static final int DAY_ID=1;

    private static final String DEFAULT_SERVER_URL="http://localhost:8080/skitrak";
    private static final int DEFAULT_MAIN_THREADS=200;
    private static final int DEFAULT_NUM_RESORTS=10;
    private static final int CONNECT_TIMEOUT_SECONDS=10;
    private static final int PROGRESS_INTERVAL_MS=10_000;
    private static final int PROGRESS_INTERVAL_SECONDS=10;
    private static final double MILLIS_PER_SECOND=1000.0;

    /**
     * Runs the load test: subscribe, generate, warmup, main phase, then print the results.
     *
     * @param args server URL, number of main phase threads, and number of resorts
     * @throws Exception if the test is interrupted
     */
    public static void main(String[] args) throws Exception {
        String serverUrl = args.length > 0 ? args[0] : DEFAULT_SERVER_URL;
        int mainThreads = args.length > 1 ? Integer.parseInt(args[1]) : DEFAULT_MAIN_THREADS;
        int numResorts = args.length > 2 ? Integer.parseInt(args[2]) : DEFAULT_NUM_RESORTS;
        String wsUrl = serverUrl.replaceFirst("^http", "ws");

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

        long start = System.currentTimeMillis();
        startProgressThread(start, success, failed);

        //Warmup phase: 32 threads send 1000 swipes each
        CountDownLatch warmupLatch = new CountDownLatch(WARMUP_THREADS);
        for (int i = 0; i < WARMUP_THREADS; i++) {
            new Thread(new SwipeSender(queue, WARMUP_PER_THREAD, httpClient, serverUrl,
                    success, failed, warmupLatch)).start();
        }
        warmupLatch.await();
        long warmupEnd = System.currentTimeMillis();
        int warmupSwipes = WARMUP_THREADS * WARMUP_PER_THREAD;

        //Main phase: split the remaining swipes evenly over the threads
        int remaining = TOTAL_SWIPES - warmupSwipes;
        CountDownLatch mainLatch = new CountDownLatch(mainThreads);
        for (int i = 0; i < mainThreads; i++) {
            int numRequests = remaining / mainThreads + (i < remaining % mainThreads ? 1 : 0);
            new Thread(new SwipeSender(queue, numRequests, httpClient, serverUrl,
                    success, failed, mainLatch)).start();
        }
        mainLatch.await();
        long end = System.currentTimeMillis();

        for (LeaderboardSubscriber subscriber : subscribers) {
            subscriber.close();
        }

        //Output results
        printIngestResults(start, warmupEnd, end, warmupSwipes, remaining, mainThreads, success, failed);
        printSubscribeResults(subscribers);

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
     * Prints the ingest results, with the warmup reported separately from the main phase.
     *
     * @param start        start time of the test in milliseconds
     * @param warmupEnd    end time of the warmup in milliseconds
     * @param end          end time of the test in milliseconds
     * @param warmupSwipes number of swipes in the warmup
     * @param mainSwipes   number of swipes in the main phase
     * @param mainThreads  number of threads in the main phase
     * @param success      counter of successful swipes
     * @param failed       counter of failed swipes
     */
    private static void printIngestResults(long start, long warmupEnd, long end, int warmupSwipes, int mainSwipes,
                                           int mainThreads, AtomicInteger success, AtomicInteger failed) {
        double warmupSec = (warmupEnd - start) / MILLIS_PER_SECOND;
        double totalSec = (end - start) / MILLIS_PER_SECOND;
        double mainSec = (end - warmupEnd) / MILLIS_PER_SECOND;

        System.out.println();
        System.out.println("========== INGEST ==========");
        System.out.println("Successful swipes:   " + success.get());
        System.out.println("Failed swipes:       " + failed.get());
        System.out.printf("Warmup time:         %.2f s (%d swipes, %.0f swipes/s)%n",
                warmupSec, warmupSwipes, warmupSwipes / warmupSec);
        System.out.printf("Main phase time:     %.2f s (%d threads, %.0f swipes/s)%n",
                mainSec, mainThreads, mainSwipes / mainSec);
        System.out.printf("Total wall time:     %.2f s%n", totalSec);
        System.out.printf("Overall throughput:  %.0f swipes/s%n", success.get() / totalSec);
        System.out.println("HTTP connections:    1 shared keep-alive pool, up to "
                + Math.max(WARMUP_THREADS, mainThreads) + " concurrent connections (1 per sender thread)");

        if (!SwipeSender.getErrors().isEmpty()) {
            System.out.println("Errors by type (every failed attempt, incl. retries):");
            SwipeSender.getErrors().forEach((type, count) -> System.out.println("  " + count.get() + " x " + type));
        }
    }

    /**
     * Prints the updates, connect time and reconnects of every subscriber, and the push latency.
     *
     * @param subscribers one subscriber per resort
     */
    private static void printSubscribeResults(List<LeaderboardSubscriber> subscribers) {
        System.out.println();
        System.out.println("========== SUBSCRIBE ==========");
        int totalUpdates = 0;
        int totalConnections = 0;
        int totalReconnects = 0;
        List<Long> allLatencies = new ArrayList<>();
        for (LeaderboardSubscriber subscriber : subscribers) {
            System.out.printf("resort %2d: updates=%d, connect time=%d ms, reconnects=%d%n",
                    subscriber.getResortID(), subscriber.getReceived(), subscriber.getFirstConnectMs(),
                    subscriber.getReconnects());
            totalUpdates += subscriber.getReceived();
            totalConnections += subscriber.getConnections();
            totalReconnects += subscriber.getReconnects();
            allLatencies.addAll(subscriber.getPushLatencies());
        }
        System.out.println("Total leaderboard updates: " + totalUpdates);
        System.out.println("WebSocket connections: " + totalConnections + ", reconnections: " + totalReconnects);

        if (!allLatencies.isEmpty()) {
            Collections.sort(allLatencies);
            long sum = 0;
            for (long latency : allLatencies) {
                sum += latency;
            }
            System.out.printf("Push latency: mean=%.1f ms, median=%d ms, max=%d ms%n",
                    (double) sum / allLatencies.size(),
                    allLatencies.get(allLatencies.size() / 2),
                    allLatencies.get(allLatencies.size() - 1));
        }
    }
}
