import com.google.gson.JsonParser;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import javax.websocket.OnClose;
import javax.websocket.OnError;
import javax.websocket.OnOpen;
import javax.websocket.Session;
import javax.websocket.server.PathParam;
import javax.websocket.server.ServerEndpoint;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * /leaderboard/{resortID}: pushes real leaderboards to this server's own subscribers.
 *
 * Backplane: the consumer publishes each resort's leaderboard snapshot (JSON with "resortID")
 * to the fanout exchange leaderboard.fanout. Every server binds its own queue to it and pushes
 * each snapshot to the sessions it holds for that resort.
 *
 * The queue is server-named, exclusive and auto-delete: it disappears with this server's connection,
 * so a dead server leaves nothing behind. Snapshots replace each other, so the queue keeps only
 * recent ones (drop oldest, 5 s TTL) and uses auto-ack.
 *
 * Reconnection uses the client library's automatic recovery, which re-declares the queue,
 * re-binds it and restarts consuming. Snapshots missed during a drop are replaced by the
 * consumer's next publish for that resort.
 */
@ServerEndpoint("/leaderboard/{resortID}")
public class LeaderboardEndpoint {

    public static final String FANOUT = "leaderboard.fanout";

    // resortID -> sessions on this server subscribed to that resort
    private static final Map<String, Set<Session>> subscribers = new ConcurrentHashMap<>();
    // resortID -> latest snapshot, sent to new subscribers right away
    private static final Map<String, String> latest = new ConcurrentHashMap<>();

    private static volatile Connection backplane;

    /**
     * Pings every open session every 30 s. A ping counts as traffic for the ALB, so a quiet
     * connection is not closed by its idle timeout (120 s) even when no leaderboards flow.
     */
    private static final ScheduledExecutorService pinger = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "websocket-ping");
        t.setDaemon(true);
        return t;
    });
    static final long PING_INTERVAL_S = 30;

    @OnOpen
    public void onOpen(Session session, @PathParam("resortID") String resortID) {
        subscribers.computeIfAbsent(resortID, k -> ConcurrentHashMap.newKeySet()).add(session);
        String snapshot = latest.get(resortID);
        if (snapshot != null) send(session, snapshot);
    }

    @OnClose
    public void onClose(Session session, @PathParam("resortID") String resortID) {
        removeSession(session, resortID);
    }

    @OnError
    public void onError(Session session, Throwable t, @PathParam("resortID") String resortID) {
        System.err.println("websocket error: " + t.getMessage());
        removeSession(session, resortID);
    }

    /** Opens the backplane connection and starts consuming. Called once at startup. */
    static void startBackplane(ConnectionFactory factory) throws IOException, TimeoutException {
        factory.setAutomaticRecoveryEnabled(true);
        Connection conn = factory.newConnection();
        Channel ch = conn.createChannel();
        ch.exchangeDeclare(FANOUT, BuiltinExchangeType.FANOUT, true);
        String queue = ch.queueDeclare("", false, true, true, Map.of(
                "x-max-length", 1000,
                "x-overflow", "drop-head",
                "x-message-ttl", 5000)).getQueue();
        ch.queueBind(queue, FANOUT, "");
        ch.basicConsume(queue, true,
                (tag, delivery) -> onSnapshot(new String(delivery.getBody(), StandardCharsets.UTF_8)),
                tag -> { });
        backplane = conn;
        pinger.scheduleAtFixedRate(LeaderboardEndpoint::pingAll, PING_INTERVAL_S, PING_INTERVAL_S, TimeUnit.SECONDS);
    }

    /** Sends a ping to every open session. Closed sessions are removed by onClose. */
    static void pingAll() {
        for (Set<Session> sessions : subscribers.values()) {
            for (Session s : sessions) {
                if (!s.isOpen()) continue;
                try {
                    s.getAsyncRemote().sendPing(ByteBuffer.allocate(0));
                } catch (Exception e) {
                    // a send is in progress or the connection is closing; that traffic counts too
                }
            }
        }
    }

    static void stopBackplane() {
        pinger.shutdownNow();
        Connection conn = backplane;
        backplane = null;
        if (conn != null) {
            try {
                conn.close();
            } catch (Exception ignored) {
                // shutting down
            }
        }
    }

    /** One snapshot from the backplane: remember it and push it to this server's subscribers for that resort. */
    static void onSnapshot(String json) {
        String resortID;
        try {
            resortID = JsonParser.parseString(json).getAsJsonObject().get("resortID").getAsString();
        } catch (RuntimeException e) {
            System.err.println("bad leaderboard message: " + e.getMessage());
            return;
        }
        latest.put(resortID, json);
        Set<Session> sessions = subscribers.get(resortID);
        if (sessions == null) return;
        for (Session s : sessions) {
            if (s.isOpen()) send(s, json); // closed sessions are removed by onClose
        }
    }

    private static void send(Session session, String json) {
        try {
            session.getAsyncRemote().sendText(json);
        } catch (IllegalStateException e) {
            // previous send to this client still in progress: skip, the next snapshot replaces this one
        }
    }

    private static void removeSession(Session session, String resortID) {
        Set<Session> set = subscribers.get(resortID);
        if (set != null) set.remove(session);
    }
}
