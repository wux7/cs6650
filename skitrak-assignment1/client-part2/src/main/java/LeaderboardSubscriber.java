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
 * Represents one persistent WebSocket connection to /leaderboard/{resortID}.
 * It uses the JDK's built-in WebSocket client (java.net.http), so no extra library is needed.
 * It reconnects if the connection drops while the test is still running.
 */
public class LeaderboardSubscriber implements WebSocket.Listener {
    private static final int RECONNECT_DELAY_MS=1000;
    private static final int NANOS_TO_MILLIS=1_000_000;
    private static final String SERVER_TIMESTAMP_KEY="\"serverTimestamp\":\"";

    private final int resortID;
    private final String url;
    private final HttpClient client;

    private volatile boolean running = true;
    private volatile WebSocket webSocket;
    private final AtomicBoolean reconnecting = new AtomicBoolean(false);
    private final StringBuilder buffer = new StringBuilder();

    //Statistics
    private final AtomicInteger received = new AtomicInteger();
    private final AtomicInteger connections = new AtomicInteger();
    private final AtomicInteger reconnects = new AtomicInteger();
    private volatile long firstConnectMs = -1;
    private final List<Long> pushLatencies = Collections.synchronizedList(new ArrayList<>());

    /**
     * Constructs a new leaderboard subscriber.
     *
     * @param resortID  resort to subscribe to
     * @param wsBaseUrl WebSocket base URL of the server, for example ws://host:8080/skitrak
     * @param client    HTTP client used to open the WebSocket
     */
    public LeaderboardSubscriber(int resortID, String wsBaseUrl, HttpClient client) {
        this.resortID = resortID;
        this.url = wsBaseUrl + "/leaderboard/" + resortID;
        this.client = client;
    }

    /**
     * Opens the WebSocket and records how long the handshake took.
     */
    public void connect() {
        long start = System.nanoTime();
        webSocket = client.newWebSocketBuilder().buildAsync(URI.create(url), this).join();
        long connectMs = (System.nanoTime() - start) / NANOS_TO_MILLIS;
        if (firstConnectMs < 0) {
            firstConnectMs = connectMs;
        }
        connections.incrementAndGet();
    }

    /**
     * Stops reconnecting and closes the WebSocket.
     */
    public void close() {
        running = false;
        if (webSocket != null) {
            try {
                webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "done").join();
            } catch (Exception ignored) {
            }
        }
    }

    /**
     * Asks for the first message when the connection opens.
     *
     * @param webSocket the opened WebSocket
     */
    @Override
    public void onOpen(WebSocket webSocket) {
        webSocket.request(1);
    }

    /**
     * Collects the parts of a text message, handles the whole message, and asks for the next one.
     *
     * @param webSocket the WebSocket that received the text
     * @param data      part of the message
     * @param last      true if this is the last part of the message
     * @return null, the message is handled right away
     */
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

    /**
     * Counts the message and records its push latency.
     *
     * @param message     the whole leaderboard message
     * @param receiveTime time the message was received in milliseconds
     */
    private void handleMessage(String message, long receiveTime) {
        received.incrementAndGet();

        //Read "serverTimestamp":"2026-01-20T18:03:12.481Z" without a JSON library
        int keyIndex = message.indexOf(SERVER_TIMESTAMP_KEY);
        if (keyIndex < 0) {
            return;
        }
        int start = keyIndex + SERVER_TIMESTAMP_KEY.length();
        int end = message.indexOf('"', start);
        try {
            long serverTime = Instant.parse(message.substring(start, end)).toEpochMilli();
            pushLatencies.add(receiveTime - serverTime);
        } catch (Exception ignored) {
        }
    }

    /**
     * Reconnects if the connection is closed while the test is running.
     *
     * @param webSocket  the closed WebSocket
     * @param statusCode close status code
     * @param reason     close reason
     * @return null
     */
    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
        if (running) {
            reconnect();
        }
        return null;
    }

    /**
     * Reconnects if there is an error while the test is running.
     *
     * @param webSocket the WebSocket with the error
     * @param error     the error
     */
    @Override
    public void onError(WebSocket webSocket, Throwable error) {
        if (running) {
            reconnect();
        }
    }

    /**
     * Reconnects in a background thread so the listener is not blocked.
     * Only one reconnect runs at a time, and it tries again every second until it works.
     */
    public void reconnect() {
        if (!reconnecting.compareAndSet(false, true)) {
            return;
        }
        new Thread(() -> {
            while (running) {
                try {
                    Thread.sleep(RECONNECT_DELAY_MS);

                    //Drop any half message from the old connection
                    buffer.setLength(0);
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

    //Getters

    /**
     * @return resort this subscriber listens to
     */
    public int getResortID() {
        return resortID;
    }

    /**
     * @return number of leaderboard messages received
     */
    public int getReceived() {
        return received.get();
    }

    /**
     * @return number of successful connections, including reconnects
     */
    public int getConnections() {
        return connections.get();
    }

    /**
     * @return number of reconnects
     */
    public int getReconnects() {
        return reconnects.get();
    }

    /**
     * @return time of the first handshake in milliseconds
     */
    public long getFirstConnectMs() {
        return firstConnectMs;
    }

    /**
     * @return push latency of every message in milliseconds
     */
    public List<Long> getPushLatencies() {
        return pushLatencies;
    }
}
