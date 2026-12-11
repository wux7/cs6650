import org.junit.jupiter.api.Test;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.sql.DataSource;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.reflect.Proxy;
import java.sql.SQLTransientConnectionException;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Checks the HTTP behaviour of GET /metrics with a fake DataSource. The SQL itself needs a real
 * Postgres and is not run here.
 */
class MetricsServletTest {

    private final MetricsServlet servlet = new MetricsServlet();
    private int status;
    private String body;

    /** A DataSource whose getConnection always fails, like Hikari when the database is down. */
    private static DataSource databaseDown() {
        return (DataSource) Proxy.newProxyInstance(MetricsServletTest.class.getClassLoader(),
                new Class<?>[]{DataSource.class}, (proxy, m, args) -> {
                    if (m.getName().equals("getConnection")) {
                        throw new SQLTransientConnectionException("connection is not available, request timed out");
                    }
                    return null;
                });
    }

    @Test
    void databaseDownReturns503() throws Exception {
        servlet.configure(databaseDown());
        get(Map.of());
        assertEquals(503, status);
        assertTrue(body.contains("metrics unavailable"));
    }

    @Test
    void invalidParameterReturns400WithoutTouchingTheDatabase() throws Exception {
        servlet.configure(null); // would throw if used
        for (Map<String, String> params : new Map[]{
                Map.of("skierID", "abc"), Map.of("resortID", "0"), Map.of("dayID", "-1"),
                Map.of("start", "yesterday"), Map.of("end", "2026-12-06 10:00:00")}) {
            get(params);
            assertEquals(400, status, params.toString());
        }
    }

    // ---- fake servlet objects ----

    private void get(Map<String, String> params) throws Exception {
        HttpServletRequest req = (HttpServletRequest) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[]{HttpServletRequest.class},
                (proxy, m, args) -> m.getName().equals("getParameter") ? params.get((String) args[0]) : null);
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
