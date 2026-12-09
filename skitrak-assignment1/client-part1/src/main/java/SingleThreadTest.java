import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

/**
 * Single thread test for the Little's Law prediction.
 * Sends N swipes one at a time from one thread and reports the average round trip time.
 * Usage: java -cp client-part1.jar SingleThreadTest serverUrl [n]
 */
public class SingleThreadTest {
    private static final String DEFAULT_SERVER_URL="http://localhost:8080/skitrak";
    private static final int DEFAULT_REQUESTS=1000;
    private static final double NANOS_TO_MILLIS=1e6;
    private static final double MILLIS_PER_SECOND=1000.0;
    private static final int[] PREDICTION_THREADS={32, 64, 128, 200, 256};

    /**
     * Measures the single thread round trip time and prints the Little's Law predictions.
     *
     * @param args server URL and number of requests
     * @throws Exception if a request fails
     */
    public static void main(String[] args) throws Exception {
        String serverUrl = args.length > 0 ? args[0] : DEFAULT_SERVER_URL;
        int n = args.length > 1 ? Integer.parseInt(args[1]) : DEFAULT_REQUESTS;

        HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        SwipeEvent event = new SwipeEvent(1, 1, 1, 2026, 1, 1);
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(serverUrl + event.getPath()))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(event.getBody()))
                .build();

        //The first request includes the TCP connection setup, so measure it separately
        long firstStart = System.nanoTime();
        client.send(request, HttpResponse.BodyHandlers.discarding());
        double firstMs = (System.nanoTime() - firstStart) / NANOS_TO_MILLIS;

        //Send n requests one at a time on the same connection
        long start = System.nanoTime();
        for (int i = 0; i < n; i++) {
            client.send(request, HttpResponse.BodyHandlers.discarding());
        }
        double averageMs = (System.nanoTime() - start) / NANOS_TO_MILLIS / n;

        System.out.printf("First request (with connection setup): %.2f ms%n", firstMs);
        System.out.printf("Average RTT over %d requests (keep-alive): %.2f ms%n", n, averageMs);
        System.out.printf("Single thread throughput: %.0f req/s%n", MILLIS_PER_SECOND / averageMs);

        //Little's Law: throughput = threads / round trip time
        for (int threads : PREDICTION_THREADS) {
            System.out.printf("Little's Law prediction with %d threads: %.0f req/s%n",
                    threads, threads * MILLIS_PER_SECOND / averageMs);
        }
    }
}
