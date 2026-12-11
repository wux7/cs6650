import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.MessageProperties;

import javax.servlet.ServletException;
import javax.servlet.annotation.WebServlet;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Scanner;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * POST /skiers/{resortID}/seasons/{seasonID}/days/{dayID}/skiers/{skierID}
 * Body: {"time": 217, "liftID": 21, "eventId": "uuid"}  (eventId is made by the client and reused on retries)
 *
 * Looks up the lift's vertical, publishes to resort.{resortID}, waits for the broker's confirm.
 * 201 = confirmed, 400 = invalid, 503 = not confirmed (client retries),
 * 429 = over this server's rate limit (RATE_LIMIT_PER_SERVER), checked before touching RabbitMQ (client retries).
 *
 * GET /skiers/{skierID}/stats
 * The skier's runs, vertical and favorite lift per resort/day, plus totals, read from the database.
 * 200 = stats (a skier with no swipes gets zero totals and an empty list), 400 = invalid, 503 = database down.
 */
@WebServlet(urlPatterns = "/skiers/*", loadOnStartup = 1)
public class SkierServlet extends HttpServlet {

    private static final long CONFIRM_TIMEOUT_MS = 1000;
    private static final int NUM_LIFTS = 40;
    static final int MAX_DAY = 366;

    /**
     * Outcome unknown (confirm timed out, or the channel closed while waiting): the swipe may be in the
     * queue, so the client's retry can be a duplicate (dedupe catches it).
     */
    static final AtomicLong confirmTimeouts = new AtomicLong();
    /** Broker refused, e.g. the queue is full. */
    static final AtomicLong nacks = new AtomicLong();
    /** Swipes rejected with 429 by the rate limiter. */
    static final AtomicLong rateLimited = new AtomicLong();

    private final Gson gson = new Gson();
    private final int[] verticalByLift = new int[NUM_LIFTS + 1];
    private ChannelPool pool;
    private String serverId;
    private StatsSource stats;
    /** Null means no limit. */
    private TokenBucket limiter;

    @Override
    public void init() throws ServletException {
        try {
            configure((ChannelPool) getServletContext().getAttribute(AppContextListener.POOL),
                    (String) getServletContext().getAttribute(AppContextListener.SERVER_ID));
            stats = (StatsSource) getServletContext().getAttribute(AppContextListener.STATS);
            limiter = (TokenBucket) getServletContext().getAttribute(AppContextListener.LIMITER);
        } catch (IOException e) {
            throw new ServletException(e.getMessage(), e);
        }
    }

    /** Separate from init() so tests can set a limit. Null means no limit. */
    void configureRateLimit(TokenBucket limiter) {
        this.limiter = limiter;
    }

    /** Separate from init() so tests can pass a fake. */
    void configureStats(StatsSource stats) {
        this.stats = stats;
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse res) throws IOException {
        res.setContentType("application/json");

        // pathInfo looks like: /123/stats
        String[] parts = req.getPathInfo() == null ? new String[0] : req.getPathInfo().split("/");
        if (parts.length != 3 || !parts[2].equals("stats") || !isPositiveInt(parts[1])) {
            reply(res, 400, "invalid url, expected /skiers/{skierID}/stats");
            return;
        }
        int skierID = Integer.parseInt(parts[1]);

        List<StatsSource.DayStats> days;
        try {
            days = stats.forSkier(skierID);
        } catch (SQLException e) {
            System.err.println("stats for skier " + skierID + " failed: " + e.getMessage());
            reply(res, 503, "stats unavailable, retry");
            return;
        }

        long totalRuns = 0;
        long totalVertical = 0;
        JsonArray byDay = new JsonArray();
        for (StatsSource.DayStats d : days) {
            totalRuns += d.runs;
            totalVertical += d.vertical;
            JsonObject day = new JsonObject();
            day.addProperty("resortID", d.resortID);
            day.addProperty("dayID", d.dayID);
            day.addProperty("runs", d.runs);
            day.addProperty("vertical", d.vertical);
            day.addProperty("favoriteLift", d.favoriteLift);
            byDay.add(day);
        }
        JsonObject body = new JsonObject();
        body.addProperty("skierID", skierID);
        body.addProperty("totalRuns", totalRuns);
        body.addProperty("totalVertical", totalVertical);
        body.add("days", byDay);

        res.setStatus(200);
        res.getWriter().write(body.toString());
    }

    /** Separate from init() so tests can call it without a container. */
    void configure(ChannelPool pool, String serverId) throws IOException {
        this.pool = pool;
        this.serverId = serverId;
        loadLiftVerticals();
    }

    @Override
    protected void doPost(HttpServletRequest req, HttpServletResponse res) throws IOException {
        res.setContentType("application/json");

        // First, so a rejected swipe costs RabbitMQ nothing.
        if (limiter != null && !limiter.tryAcquire()) {
            rateLimited.incrementAndGet();
            res.setHeader("Retry-After", "1");
            reply(res, 429, "rate limit, retry");
            return;
        }

        // pathInfo looks like: /1/seasons/2026/days/1/skiers/123
        String[] parts = req.getPathInfo() == null ? new String[0] : req.getPathInfo().split("/");
        if (parts.length != 8 || !parts[2].equals("seasons") || !parts[4].equals("days") || !parts[6].equals("skiers")
                || !isPositiveInt(parts[1]) || !isPositiveInt(parts[3]) || !isPositiveInt(parts[5]) || !isPositiveInt(parts[7])) {
            reply(res, 400, "invalid url");
            return;
        }
        int resortID = Integer.parseInt(parts[1]);
        if (resortID > AppContextListener.NUM_RESORTS) {
            reply(res, 400, "unknown resort"); // no queue for it: the broker would confirm and drop it
            return;
        }
        if (Integer.parseInt(parts[5]) > MAX_DAY) {
            reply(res, 400, "dayID must be 1-" + MAX_DAY); // day_id is a smallint in the database
            return;
        }

        LiftRide ride;
        try {
            ride = gson.fromJson(readBody(req), LiftRide.class);
        } catch (JsonParseException e) {
            reply(res, 400, "invalid json");
            return;
        }
        if (ride == null || ride.getTime() == null || ride.getLiftID() == null
                || ride.getTime() < 1 || ride.getTime() > 360
                || ride.getLiftID() < 1 || ride.getLiftID() > NUM_LIFTS
                || !isUuid(ride.getEventId())) {
            reply(res, 400, "invalid lift ride");
            return;
        }

        JsonObject msg = new JsonObject();
        msg.addProperty("eventId", ride.getEventId());
        msg.addProperty("resortID", parts[1]);
        msg.addProperty("dayID", parts[5]);
        msg.addProperty("skierID", parts[7]);
        msg.addProperty("liftID", String.valueOf(ride.getLiftID()));
        msg.addProperty("vertical", verticalByLift[ride.getLiftID()]);
        msg.addProperty("time", ride.getTime());
        msg.addProperty("timestamp", Instant.now().toString());
        msg.addProperty("serverId", serverId);

        if (publish("resort." + resortID, msg.toString().getBytes(StandardCharsets.UTF_8))) {
            reply(res, 201, "swipe recorded");
        } else {
            reply(res, 503, "not confirmed, retry");
        }
    }

    /** Borrow a channel, publish, wait for the confirm, return the channel. True only if confirmed. */
    private boolean publish(String routingKey, byte[] body) {
        Channel ch;
        try {
            ch = pool.borrowChannel();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
        if (ch == null) return false; // no free channel, or broker down

        try {
            try {
                ch.basicPublish(AppContextListener.EXCHANGE, routingKey, MessageProperties.PERSISTENT_TEXT_PLAIN, body);
            } catch (Exception e) {
                return false; // could not send on a broken channel: a plain failure
            }
            try {
                ch.waitForConfirmsOrDie(CONFIRM_TIMEOUT_MS); // one publish per borrow, so this waits for just this message
                return true;
            } catch (IOException e) {
                nacks.incrementAndGet(); // broker refused, e.g. the queue is full
            } catch (Exception e) {
                // timeout, channel closed while waiting, or interrupted: the swipe may be in the queue
                confirmTimeouts.incrementAndGet();
                if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            }
            return false;
        } finally {
            pool.returnChannel(ch); // a nack or timeout closed the channel; the pool replaces it on the next borrow
        }
    }

    /** Reads lift-verticals.csv from the classpath: one "liftID,vertical" per line, all 40 lifts. */
    private void loadLiftVerticals() throws IOException {
        InputStream in = SkierServlet.class.getResourceAsStream("/lift-verticals.csv");
        if (in == null) throw new IOException("lift-verticals.csv not found; copy the starter repo's lift table there");
        try (Scanner sc = new Scanner(in, StandardCharsets.UTF_8)) {
            while (sc.hasNextLine()) {
                String line = sc.nextLine().trim();
                if (line.isEmpty() || line.startsWith("#")) continue;
                String[] kv = line.split(",");
                verticalByLift[Integer.parseInt(kv[0].trim())] = Integer.parseInt(kv[1].trim());
            }
        }
        for (int lift = 1; lift <= NUM_LIFTS; lift++) {
            if (verticalByLift[lift] == 0) throw new IOException("lift-verticals.csv has no vertical for lift " + lift);
        }
    }

    private static boolean isPositiveInt(String s) {
        try {
            return Integer.parseInt(s) > 0;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private static boolean isUuid(String s) {
        try {
            return s != null && s.length() == 36 && UUID.fromString(s) != null;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static String readBody(HttpServletRequest req) throws IOException {
        StringBuilder sb = new StringBuilder();
        try (BufferedReader reader = req.getReader()) {
            String line;
            while ((line = reader.readLine()) != null) sb.append(line);
        }
        return sb.toString();
    }

    private static void reply(HttpServletResponse res, int status, String message) throws IOException {
        res.setStatus(status);
        res.getWriter().write("{\"message\":\"" + message + "\"}");
    }
}
