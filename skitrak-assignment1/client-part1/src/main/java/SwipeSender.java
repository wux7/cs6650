import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Represents one sender thread. It takes swipes from the shared queue and POSTs them
 * to the server, sends exactly numRequests swipes, and then exits.
 */
public class SwipeSender implements Runnable {
    private static final int MAX_RETRIES=5;
    private static final long BASE_BACKOFF_MS=50;
    private static final int REQUEST_TIMEOUT_SECONDS=10;
    private static final int STATUS_CREATED=201;

    //Map from error type to count, printed at the end to see why requests fail
    private static final Map<String, AtomicInteger> ERRORS=new ConcurrentHashMap<>();

    private final BlockingQueue<SwipeEvent> queue;
    private final int numRequests;
    private final HttpClient client;
    private final String baseUrl;
    private final AtomicInteger success;
    private final AtomicInteger failed;
    private final CountDownLatch latch;

    /**
     * Constructs a new sender.
     *
     * @param queue       shared queue of generated swipes
     * @param numRequests number of swipes this thread sends
     * @param client      shared HTTP client, it keeps connections alive and reuses them
     * @param baseUrl     base URL of the server
     * @param success     shared counter of successful swipes
     * @param failed      shared counter of failed swipes
     * @param latch       latch counted down when this thread is done
     */
    public SwipeSender(BlockingQueue<SwipeEvent> queue, int numRequests, HttpClient client, String baseUrl,
                       AtomicInteger success, AtomicInteger failed, CountDownLatch latch) {
        this.queue = queue;
        this.numRequests = numRequests;
        this.client = client;
        this.baseUrl = baseUrl;
        this.success = success;
        this.failed = failed;
        this.latch = latch;
    }

    /**
     * Takes numRequests swipes from the queue, sends each one, and counts the result.
     */
    @Override
    public void run() {
        try {
            for (int i = 0; i < numRequests; i++) {
                SwipeEvent event = queue.take();
                if (send(event)) {
                    success.incrementAndGet();
                } else {
                    failed.incrementAndGet();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            latch.countDown();
        }
    }

    /**
     * Sends one swipe. It makes a first try and up to 5 retries with
     * exponential backoff (50, 100, 200, 400, 800 ms).
     *
     * @param event swipe to send
     * @return true if the server returned 201, false after all retries failed
     * @throws InterruptedException if the thread is interrupted while waiting
     */
    private boolean send(SwipeEvent event) throws InterruptedException {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + event.getPath()))
                .header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(REQUEST_TIMEOUT_SECONDS))
                .POST(HttpRequest.BodyPublishers.ofString(event.getBody()))
                .build();

        for (int attempt = 0; attempt <= MAX_RETRIES; attempt++) {
            try {
                HttpResponse<Void> response = client.send(request, HttpResponse.BodyHandlers.discarding());
                if (response.statusCode() == STATUS_CREATED) {
                    return true;
                }
                countError("HTTP " + response.statusCode());
            } catch (Exception e) {
                countError(e.getClass().getSimpleName() + ": " + e.getMessage());
            }

            //Wait before the next retry
            if (attempt < MAX_RETRIES) {
                Thread.sleep(BASE_BACKOFF_MS * (1L << attempt));
            }
        }
        return false;
    }

    /**
     * Adds one to the count of an error type.
     *
     * @param key error type
     */
    private static void countError(String key) {
        ERRORS.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
    }

    /**
     * @return map from error type to count, shared by all sender threads
     */
    public static Map<String, AtomicInteger> getErrors() {
        return ERRORS;
    }
}
