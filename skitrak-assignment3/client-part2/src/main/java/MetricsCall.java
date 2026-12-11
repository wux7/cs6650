import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * After the load test: waits until every swipe is saved, then calls GET /metrics.
 *
 * The consumer acks a swipe only after it is committed to Postgres, so when every resort.N
 * queue has 0 messages (ready + unacked), every swipe is saved (or in the DLQ).
 */
class MetricsCall {

    static final Duration GIVE_UP_AFTER = Duration.ofMinutes(10);
    /** RabbitMQ's management API refreshes its numbers every 5 s, so polling faster adds nothing. */
    static final long POLL_MS = 5_000;

    private static final Pattern MESSAGES = Pattern.compile("\"messages\":(\\d+)");

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

    /**
     * Polls the management API until all resort queues are empty on two polls in a row.
     * Returns false if that doesn't happen within GIVE_UP_AFTER.
     */
    boolean waitForEmptyQueues(String mgmtUrl, String user, String pass, int numResorts) throws InterruptedException {
        String auth = "Basic " + Base64.getEncoder().encodeToString((user + ":" + pass).getBytes(StandardCharsets.UTF_8));
        long deadline = System.currentTimeMillis() + GIVE_UP_AFTER.toMillis();
        int emptyPolls = 0;
        while (System.currentTimeMillis() < deadline) {
            long left = queuedMessages(mgmtUrl, auth, numResorts);
            System.out.println("waiting for the consumer to save everything: " + (left < 0 ? "unknown" : left)
                    + " swipes still in the queues");
            emptyPolls = left == 0 ? emptyPolls + 1 : 0;
            if (emptyPolls == 2) return true;
            Thread.sleep(POLL_MS);
        }
        return false;
    }

    /** Sum of messages (ready + unacked) in resort.1..N, or -1 if any queue can't be read. */
    private long queuedMessages(String mgmtUrl, String auth, int numResorts) throws InterruptedException {
        long total = 0;
        for (int r = 1; r <= numResorts; r++) {
            try {
                HttpRequest req = HttpRequest.newBuilder(URI.create(mgmtUrl + "/api/queues/%2F/resort." + r))
                        .header("Authorization", auth).timeout(Duration.ofSeconds(10)).GET().build();
                HttpResponse<String> res = http.send(req, HttpResponse.BodyHandlers.ofString());
                if (res.statusCode() != 200) return -1;
                // A queue that has had no traffic yet has no "messages" field: it holds nothing.
                Matcher m = MESSAGES.matcher(res.body());
                if (m.find()) total += Long.parseLong(m.group(1));
            } catch (java.io.IOException e) {
                return -1;
            }
        }
        return total;
    }

    /** GET {serverUrl}/metrics. Returns the body, or null on failure. */
    String fetchMetrics(String serverUrl) throws InterruptedException {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(serverUrl + "/metrics"))
                    .timeout(Duration.ofMinutes(2)).GET().build();
            HttpResponse<String> res = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (res.statusCode() == 200) return res.body();
            System.err.println("/metrics returned " + res.statusCode() + ": " + res.body());
        } catch (java.io.IOException e) {
            System.err.println("/metrics failed: " + e.getMessage());
        }
        return null;
    }

    /** Indents JSON for the log, 2 spaces per level. Assumes valid JSON. */
    static String pretty(String json) {
        StringBuilder out = new StringBuilder();
        int indent = 0;
        boolean inString = false;
        for (int i = 0; i < json.length(); i++) {
            char c = json.charAt(i);
            if (inString) {
                out.append(c);
                if (c == '\\') out.append(json.charAt(++i));
                else if (c == '"') inString = false;
                continue;
            }
            switch (c) {
                case '"': inString = true; out.append(c); break;
                case '{': case '[':
                    char next = i + 1 < json.length() ? json.charAt(i + 1) : ' ';
                    if (next == '}' || next == ']') { out.append(c).append(next); i++; break; } // empty: {} or []
                    indent++;
                    out.append(c).append('\n').append("  ".repeat(indent));
                    break;
                case '}': case ']': indent--; out.append('\n').append("  ".repeat(indent)).append(c); break;
                case ',': out.append(",\n").append("  ".repeat(indent)); break;
                case ':': out.append(": "); break;
                default: out.append(c);
            }
        }
        return out.toString();
    }
}
