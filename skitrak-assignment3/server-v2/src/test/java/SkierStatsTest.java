import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Test;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** Drives SkierServlet.doGet with fake request/response objects and a fake stats source. */
class SkierStatsTest {

    private final SkierServlet servlet = new SkierServlet();
    private int status;
    private String body;

    @Test
    void returnsPerDayStatsAndTotals() throws Exception {
        servlet.configureStats(skierID -> List.of(
                new StatsSource.DayStats(3, 1, 4, 1200, 21),
                new StatsSource.DayStats(5, 2, 2, 500, 7)));

        get("/123/stats");
        assertEquals(200, status);
        JsonObject json = JsonParser.parseString(body).getAsJsonObject();
        assertEquals(123, json.get("skierID").getAsInt());
        assertEquals(6, json.get("totalRuns").getAsLong());
        assertEquals(1700, json.get("totalVertical").getAsLong());

        JsonArray days = json.getAsJsonArray("days");
        assertEquals(2, days.size());
        JsonObject first = days.get(0).getAsJsonObject();
        assertEquals(3, first.get("resortID").getAsInt());
        assertEquals(1, first.get("dayID").getAsInt());
        assertEquals(4, first.get("runs").getAsLong());
        assertEquals(1200, first.get("vertical").getAsLong());
        assertEquals(21, first.get("favoriteLift").getAsInt());
    }

    @Test
    void skierWithNoSwipesGetsEmptyResult() throws Exception {
        servlet.configureStats(skierID -> List.of());

        get("/999/stats");
        assertEquals(200, status);
        JsonObject json = JsonParser.parseString(body).getAsJsonObject();
        assertEquals(0, json.get("totalRuns").getAsLong());
        assertEquals(0, json.get("totalVertical").getAsLong());
        assertEquals(0, json.getAsJsonArray("days").size());
    }

    @Test
    void databaseDownReturns503() throws Exception {
        servlet.configureStats(skierID -> {
            throw new SQLTransientConnectionException("connection is not available, request timed out");
        });
        get("/123/stats");
        assertEquals(503, status);

        servlet.configureStats(skierID -> { throw new SQLException("query timed out", "57014"); });
        get("/123/stats");
        assertEquals(503, status);
    }

    @Test
    void invalidUrlReturns400() throws Exception {
        servlet.configureStats(skierID -> { throw new AssertionError("database not queried"); });
        for (String path : new String[]{"/abc/stats", "/0/stats", "/123", "/123/totals", "/123/stats/x", null}) {
            get(path);
            assertEquals(400, status, String.valueOf(path));
        }
    }

    // ---- fake servlet objects ----

    private void get(String pathInfo) throws Exception {
        HttpServletRequest req = (HttpServletRequest) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[]{HttpServletRequest.class},
                (proxy, m, args) -> m.getName().equals("getPathInfo") ? pathInfo : null);
        StringWriter out = new StringWriter();
        PrintWriter writer = new PrintWriter(out, true);
        AtomicInteger code = new AtomicInteger(200);
        HttpServletResponse res = (HttpServletResponse) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[]{HttpServletResponse.class},
                (proxy, m, args) -> {
                    switch (m.getName()) {
                        case "setStatus": code.set((Integer) args[0]); return null;
                        case "getWriter": return writer;
                        default: return null;
                    }
                });
        servlet.doGet(req, res);
        writer.flush();
        status = code.get();
        body = out.toString();
    }
}
