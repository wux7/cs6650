import javax.websocket.OnClose;
import javax.websocket.OnError;
import javax.websocket.OnOpen;
import javax.websocket.Session;
import javax.websocket.server.PathParam;
import javax.websocket.server.ServerEndpoint;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * WebSocket endpoint for the leaderboard of one resort.
 * Every 500 ms it pushes a random top 5 to every subscriber of a resort.
 * It is not connected to real swipes yet, that is part of A2.
 */
@ServerEndpoint("/leaderboard/{resortID}")
public class LeaderboardEndpoint {
    private static final int TOP_N=5;
    private static final int PUSH_INTERVAL_MS=500;
    private static final int MIN_VERTICAL=10000;
    private static final int MAX_VERTICAL=50000;
    private static final int MIN_SKIER_ID=1;
    private static final int MAX_SKIER_ID=100000;

    //Map from resortID to the sessions subscribed to that resort
    private static final Map<String, Set<Session>> subscribers = new ConcurrentHashMap<>();
    private static final ScheduledExecutorService pusher = Executors.newSingleThreadScheduledExecutor();

    //Start the timer that pushes the synthetic leaderboards
    static {
        pusher.scheduleAtFixedRate(LeaderboardEndpoint::pushAll, PUSH_INTERVAL_MS, PUSH_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    /**
     * Adds a new session to the subscribers of its resort.
     *
     * @param session  the new WebSocket session
     * @param resortID resort in the URL path
     */
    @OnOpen
    public void onOpen(Session session, @PathParam("resortID") String resortID) {
        subscribers.computeIfAbsent(resortID, k -> ConcurrentHashMap.newKeySet()).add(session);
    }

    /**
     * Removes a session when it is closed.
     *
     * @param session  the closed WebSocket session
     * @param resortID resort in the URL path
     */
    @OnClose
    public void onClose(Session session, @PathParam("resortID") String resortID) {
        removeSession(session, resortID);
    }

    /**
     * Logs the error and removes the session.
     *
     * @param session  the WebSocket session with the error
     * @param t        the error
     * @param resortID resort in the URL path
     */
    @OnError
    public void onError(Session session, Throwable t, @PathParam("resortID") String resortID) {
        System.err.println("websocket error: " + t.getMessage());
        removeSession(session, resortID);
    }

    /**
     * Removes a session from the subscribers of a resort.
     *
     * @param session  session to remove
     * @param resortID resort the session subscribed to
     */
    private static void removeSession(Session session, String resortID) {
        Set<Session> sessions = subscribers.get(resortID);
        if (sessions != null) {
            sessions.remove(session);
        }
    }

    /**
     * Sends a new synthetic leaderboard to every open session, and removes closed sessions.
     */
    private static void pushAll() {
        try {
            for (Map.Entry<String, Set<Session>> entry : subscribers.entrySet()) {
                String json = syntheticLeaderboard(entry.getKey());
                for (Session session : entry.getValue()) {
                    if (session.isOpen()) {
                        session.getAsyncRemote().sendText(json);
                    } else {
                        entry.getValue().remove(session);
                    }
                }
            }
        } catch (Exception e) {
            //Never let an exception stop the scheduled task
            System.err.println("push failed: " + e.getMessage());
        }
    }

    /**
     * Builds a random top N leaderboard, sorted by vertical from high to low.
     *
     * @param resortID resort of the leaderboard
     * @return leaderboard as a JSON string with serverTimestamp
     */
    private static String syntheticLeaderboard(String resortID) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        int[] verticals = new int[TOP_N];
        for (int i = 0; i < TOP_N; i++) {
            verticals[i] = random.nextInt(MIN_VERTICAL, MAX_VERTICAL);
        }
        Arrays.sort(verticals);

        StringBuilder json = new StringBuilder();
        json.append("{\"resortID\":\"").append(resortID).append("\",");
        json.append("\"serverTimestamp\":\"").append(Instant.now().toString()).append("\",");
        json.append("\"top\":[");
        for (int i = 0; i < TOP_N; i++) {
            if (i > 0) {
                json.append(",");
            }
            json.append("{\"rank\":").append(i + 1)
                    .append(",\"skierID\":").append(random.nextInt(MIN_SKIER_ID, MAX_SKIER_ID + 1))
                    .append(",\"vertical\":").append(verticals[TOP_N - 1 - i])
                    .append("}");
        }
        json.append("]}");
        return json.toString();
    }
}
