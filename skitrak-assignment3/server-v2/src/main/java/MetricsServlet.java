import com.google.gson.JsonArray;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;

import javax.servlet.annotation.WebServlet;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.sql.DataSource;
import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;

/**
 * GET /metrics[?skierID=1&resortID=1&dayID=1&start=...&end=...]
 *
 * Runs the 4 core queries and the analytics queries (database/queries.sql) against the swipes
 * table and returns every result with the time it took in ms. Called by the client once after a
 * load test, after the consumer has finished writing.
 *
 * The core queries need sample inputs: skierID, resortID and dayID default to 1; the active-skier
 * window (start, end, ISO-8601 like 2026-12-06T10:00:00Z) defaults to the first and last swipe in the table.
 *
 * 200 = results, 400 = invalid parameter, 503 = database down or a query took over 30 s.
 */
@WebServlet("/metrics")
public class MetricsServlet extends HttpServlet {

    static final int QUERY_TIMEOUT_S = 30;

    private DataSource db;

    @Override
    public void init() {
        db = (DataSource) getServletContext().getAttribute(AppContextListener.DB);
    }

    /** Separate from init() so tests can pass a fake. */
    void configure(DataSource db) {
        this.db = db;
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse res) throws IOException {
        res.setContentType("application/json");
        int skierID, resortID, dayID;
        OffsetDateTime start, end;
        try {
            skierID = intParam(req, "skierID");
            resortID = intParam(req, "resortID");
            dayID = intParam(req, "dayID");
            start = timeParam(req, "start");
            end = timeParam(req, "end");
        } catch (IllegalArgumentException e) {
            reply(res, 400, e.getMessage());
            return;
        }

        long started = System.currentTimeMillis();
        JsonObject body = new JsonObject();
        try (Connection conn = db.getConnection()) {
            if (start == null || end == null) {
                // default window: the whole test (fast: uses the swipes_ts index)
                try (PreparedStatement ps = conn.prepareStatement("SELECT min(ts), max(ts) FROM swipes");
                     ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    if (start == null) start = rs.getObject(1, OffsetDateTime.class);
                    if (end == null) end = rs.getObject(2, OffsetDateTime.class);
                }
            }

            JsonObject params = new JsonObject();
            params.addProperty("skierID", skierID);
            params.addProperty("resortID", resortID);
            params.addProperty("dayID", dayID);
            params.addProperty("start", String.valueOf(start));
            params.addProperty("end", String.valueOf(end));
            body.add("params", params);

            JsonObject core = new JsonObject();
            core.add("skierStats", run(conn,
                    "SELECT resort_id, day_id, count(*) AS runs, sum(vertical) AS vertical, "
                    + "mode() WITHIN GROUP (ORDER BY lift_id) AS favorite_lift "
                    + "FROM swipes WHERE skier_id = ? GROUP BY resort_id, day_id", skierID));
            core.add("resortLeaderboard", run(conn,
                    "SELECT skier_id, sum(vertical) AS vertical FROM swipes "
                    + "WHERE resort_id = ? AND day_id = ? GROUP BY skier_id ORDER BY vertical DESC LIMIT 100",
                    resortID, dayID));
            core.add("skierResorts", run(conn,
                    "SELECT resort_id, max(ts)::text AS last_activity FROM swipes "
                    + "WHERE skier_id = ? GROUP BY resort_id", skierID));
            // count(*) over SELECT DISTINCT: a hash aggregate, 2-3x faster than count(DISTINCT ...) here.
            // start/end are bound as timestamps, not text: a text::timestamptz cast is redone for every row.
            core.add("activeSkiers", run(conn,
                    "SELECT count(*) AS active_skiers FROM (SELECT DISTINCT skier_id FROM swipes "
                    + "WHERE ts >= ? AND ts <= ?) s", start, end));
            body.add("core", core);

            JsonObject analytics = new JsonObject();
            analytics.add("swipesPerMinute", run(conn,
                    "SELECT date_trunc('minute', ts)::text AS minute, count(*) AS swipes "
                    + "FROM swipes GROUP BY 1 ORDER BY 1"));
            analytics.add("swipesPerSecond", run(conn,
                    "SELECT max(n) AS peak_per_sec, round(avg(n), 1) AS avg_per_sec "
                    + "FROM (SELECT count(*) AS n FROM swipes GROUP BY date_trunc('second', ts)) s"));
            analytics.add("mostActiveSkiers", run(conn,
                    "SELECT skier_id, sum(vertical) AS vertical, count(*) AS runs FROM swipes "
                    + "GROUP BY skier_id ORDER BY vertical DESC LIMIT 10"));
            analytics.add("mostActiveResorts", run(conn,
                    "SELECT resort_id, count(*) AS swipes, count(DISTINCT skier_id) AS skiers FROM swipes "
                    + "GROUP BY resort_id ORDER BY swipes DESC LIMIT 10"));
            analytics.add("participation", run(conn,
                    "SELECT runs, count(*) AS skiers "
                    + "FROM (SELECT skier_id, count(*) AS runs FROM swipes GROUP BY skier_id) s "
                    + "GROUP BY runs ORDER BY runs"));
            body.add("analytics", analytics);
        } catch (SQLException e) {
            System.err.println("metrics failed: " + e.getMessage());
            reply(res, 503, "metrics unavailable, retry");
            return;
        }
        body.addProperty("totalMs", System.currentTimeMillis() - started);

        res.setStatus(200);
        res.getWriter().write(body.toString());
    }

    /** Runs one query and returns {"ms": time it took, "rows": [{column: value, ...}, ...]}. */
    static JsonObject run(Connection conn, String sql, Object... params) throws SQLException {
        long t0 = System.nanoTime();
        JsonArray rows = new JsonArray();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_S);
            for (int i = 0; i < params.length; i++) ps.setObject(i + 1, params[i]);
            try (ResultSet rs = ps.executeQuery()) {
                ResultSetMetaData md = rs.getMetaData();
                while (rs.next()) {
                    JsonObject row = new JsonObject();
                    for (int c = 1; c <= md.getColumnCount(); c++) {
                        Object v = rs.getObject(c);
                        if (v == null) row.add(md.getColumnLabel(c), JsonNull.INSTANCE);
                        else if (v instanceof Number) row.addProperty(md.getColumnLabel(c), (Number) v);
                        else row.addProperty(md.getColumnLabel(c), v.toString());
                    }
                    rows.add(row);
                }
            }
        }
        JsonObject result = new JsonObject();
        result.addProperty("ms", Math.round((System.nanoTime() - t0) / 100_000.0) / 10.0);
        result.add("rows", rows);
        return result;
    }

    /** A positive int parameter, 1 if missing. */
    private static int intParam(HttpServletRequest req, String name) {
        String v = req.getParameter(name);
        if (v == null) return 1;
        try {
            int n = Integer.parseInt(v);
            if (n > 0) return n;
        } catch (NumberFormatException ignored) {
            // fall through
        }
        throw new IllegalArgumentException(name + " must be a positive integer");
    }

    /** An ISO-8601 time parameter such as 2026-12-06T10:00:00Z, null if missing. */
    private static OffsetDateTime timeParam(HttpServletRequest req, String name) {
        String v = req.getParameter(name);
        if (v == null) return null;
        try {
            return OffsetDateTime.parse(v);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(name + " must be ISO-8601, e.g. 2026-12-06T10:00:00Z");
        }
    }

    private static void reply(HttpServletResponse res, int status, String message) throws IOException {
        res.setStatus(status);
        res.getWriter().write("{\"message\":\"" + message + "\"}");
    }
}
