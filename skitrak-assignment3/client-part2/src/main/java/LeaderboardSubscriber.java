import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * One persistent WebSocket connection to /leaderboard/{resortID}.
 * Uses the JDK's built-in WebSocket client (java.net.http), so no extra library.
 * Reconnects if the connection drops while the test is still running.
 */
public class LeaderboardSubscriber implements WebSocket.Listener {

    private final int resortID;
    private final String url;
    private final HttpClient client;

    private volatile boolean running = true;
    private volatile WebSocket ws;
    private final AtomicBoolean reconnecting = new AtomicBoolean(false);
    private final StringBuilder buffer = new StringBuilder();

    // stats
    public final AtomicInteger received = new AtomicInteger();
    public final AtomicInteger connections = new AtomicInteger();
    public final AtomicInteger reconnects = new AtomicInteger();
    public volatile long firstConnectMs = -1;
    public final List<Long> pushLatencies = Collections.synchronizedList(new ArrayList<>());

    public LeaderboardSubscriber(int resortID, String wsBaseUrl, HttpClient client) {
        this.resortID = resortID;
        this.url = wsBaseUrl + "/leaderboard/" + resortID;
        this.client = client;
    }

    public int getResortID() {
        return resortID;
    }

    /** connect and measure how long the handshake took */
    public void connect() {
        long start = System.nanoTime();
        ws = client.newWebSocketBuilder().buildAsync(URI.create(url), this).join();
        long ms = (System.nanoTime() - start) / 1_000_000;
        if (firstConnectMs < 0) firstConnectMs = ms;
        connections.incrementAndGet();
    }

    public void close() {
        running = false;
        if (ws != null) {
            try {
                ws.sendClose(WebSocket.NORMAL_CLOSURE, "done").join();
            } catch (Exception ignored) {
            }
        }
    }

    @Override
    public void onOpen(WebSocket webSocket) {
        webSocket.request(1);
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
        buffer.append(data);
        if (last) {
            handleMessage(buffer.toString(), System.currentTimeMillis());
            buffer.setLength(0);
        }
        webSocket.request(1);
        return null;
    }

    private void handleMessage(String msg, long receiveTime) {
        received.incrementAndGet();
        // pull out "serverTimestamp":"2026-01-20T18:03:12.481Z" without a JSON library
        String key = "\"serverTimestamp\":\"";
        int i = msg.indexOf(key);
        if (i < 0) return;
        int start = i + key.length();
        int end = msg.indexOf('"', start);
        try {
            long serverTime = Instant.parse(msg.substring(start, end)).toEpochMilli();
            pushLatencies.add(receiveTime - serverTime);
        } catch (Exception ignored) {
        }
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
        if (running) reconnect();
        return null;
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
        if (running) reconnect();
    }

    // reconnect in a background thread so we don't block the listener
    public void reconnect() {
        if (!reconnecting.compareAndSet(false, true)) return;
        new Thread(() -> {
            while (running) {
                try {
                    Thread.sleep(1000);
                    buffer.setLength(0); // drop any half message from the old connection
                    connect();
                    reconnects.incrementAndGet();
                    break;
                } catch (Exception e) {
                    System.err.println("resort " + resortID + " reconnect failed, trying again");
                }
            }
            reconnecting.set(false);
        }).start();
    }
}
