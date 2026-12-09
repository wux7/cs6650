import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Same as part 1, but every request is recorded in a list owned by this thread
 * (no locking while sending; main merges all lists at the end).
 */
public class SwipeSender implements Runnable {

    private static final int MAX_RETRIES = 5;

    // error type -> count, printed at the end to see WHY requests fail
    public static final ConcurrentHashMap<String, AtomicInteger> ERRORS = new ConcurrentHashMap<>();

    // retried attempts (each retry counts once); a swipe that still succeeds is not a failure
    public static final AtomicInteger RETRIES = new AtomicInteger();

    // 502/503/504 from the server or ALB, and -1 for a timeout or network error. Safe to resend:
    // the eventId is the same, so the consumer drops a copy that was already counted.
    static boolean retryable(int status) {
        return status == 502 || status == 503 || status == 504 || status == -1;
    }

    private static void countError(String key) {
        ERRORS.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
    }

    private final BlockingQueue<SwipeEvent> queue;
    private final int numRequests;
    private final HttpClient client;
    private final String baseUrl;
    private final AtomicInteger success;
    private final AtomicInteger failed;
    private final CountDownLatch latch;

    public final List<Record> records;

    public SwipeSender(BlockingQueue<SwipeEvent> queue, int numRequests, HttpClient client, String baseUrl,
                       AtomicInteger success, AtomicInteger failed, CountDownLatch latch) {
        this.queue = queue;
        this.numRequests = numRequests;
        this.client = client;
        this.baseUrl = baseUrl;
        this.success = success;
        this.failed = failed;
        this.latch = latch;
        this.records = new ArrayList<>(numRequests);
    }

    @Override
    public void run() {
        try {
            for (int i = 0; i < numRequests; i++) {
                SwipeEvent e = queue.take();
                if (send(e)) {
                    success.incrementAndGet();
                } else {
                    failed.incrementAndGet();
                }
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } finally {
            latch.countDown();
        }
    }

    // every attempt (including retries) is recorded with its own latency.
    // Only retryable failures are retried (see retryable); the same request, so the same eventId, is resent.
    private boolean send(SwipeEvent e) throws InterruptedException {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + e.path()))
                .header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.ofString(e.body()))
                .build();

        for (int attempt = 0; attempt <= MAX_RETRIES; attempt++) {
            long start = System.currentTimeMillis();
            int status;
            try {
                HttpResponse<Void> res = client.send(request, HttpResponse.BodyHandlers.discarding());
                status = res.statusCode();
                if (status != 201) countError("HTTP " + status);
            } catch (Exception ex) {
                status = -1; // network error
                countError(ex.getClass().getSimpleName() + ": " + ex.getMessage());
            }
            records.add(new Record(start, System.currentTimeMillis(), status, e.resortID));
            if (status == 201) {
                return true;
            }
            if (!retryable(status) || attempt == MAX_RETRIES) {
                return false; // 400s and other errors are not retried
            }
            RETRIES.incrementAndGet();
            Thread.sleep(50L * (1L << attempt)); // 50, 100, 200, 400, 800 ms
        }
        return false;
    }
}
