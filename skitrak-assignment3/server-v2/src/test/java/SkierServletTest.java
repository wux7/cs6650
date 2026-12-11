import com.google.gson.Gson;
import com.google.gson.JsonObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.BufferedReader;
import java.io.PrintWriter;
import java.io.StringReader;
import java.io.StringWriter;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** Drives SkierServlet.doPost with fake request/response objects and the fake broker. */
class SkierServletTest {

    private static final String PATH = "/3/seasons/2026/days/1/skiers/123";
    private static final String EVENT_ID = "0b6f7c1e-9a52-4c1e-8f43-2d5e6a7b8c9d";

    private final FakeBroker broker = new FakeBroker();
    private ChannelPool pool;
    private SkierServlet servlet;

    @BeforeEach
    void setUp() throws Exception {
        pool = new ChannelPool(broker.factory(), 4, 100);
        pool.init();
        servlet = new SkierServlet();
        servlet.configure(pool, "i-test");
    }

    @AfterEach
    void tearDown() {
        pool.close();
    }

    @Test
    void validSwipeIsPublishedWithVerticalAndReturns201() throws Exception {
        assertEquals(201, post(PATH, body(217, 21, EVENT_ID)));

        assertEquals(1, broker.published.size());
        FakeBroker.Published p = broker.published.get(0);
        assertEquals("skitrak.exchange", p.exchange);
        assertEquals("resort.3", p.routingKey);

        JsonObject msg = new Gson().fromJson(p.body, JsonObject.class);
        assertEquals(EVENT_ID, msg.get("eventId").getAsString());
        assertEquals("3", msg.get("resortID").getAsString());
        assertEquals("1", msg.get("dayID").getAsString());
        assertEquals("123", msg.get("skierID").getAsString());
        assertEquals("21", msg.get("liftID").getAsString());
        assertEquals(60 + 20 * 8, msg.get("vertical").getAsInt()); // from the test lift table
        assertEquals(217, msg.get("time").getAsInt());
        assertEquals("i-test", msg.get("serverId").getAsString());
        assertNotNull(java.time.Instant.parse(msg.get("timestamp").getAsString()));
    }

    @Test
    void confirmTimeoutReturns503AndIsCounted() throws Exception {
        long before = SkierServlet.confirmTimeouts.get();
        broker.confirmMode.set(FakeBroker.ConfirmMode.TIMEOUT);
        assertEquals(503, post(PATH, body(217, 21, EVENT_ID)));
        assertEquals(before + 1, SkierServlet.confirmTimeouts.get());

        broker.confirmMode.set(FakeBroker.ConfirmMode.ACK); // closed channel was replaced
        for (int i = 0; i < 4; i++) assertEquals(201, post(PATH, body(217, 21, EVENT_ID)));
    }

    @Test
    void nackReturns503AndIsCounted() throws Exception {
        long before = SkierServlet.nacks.get();
        broker.confirmMode.set(FakeBroker.ConfirmMode.NACK);
        assertEquals(503, post(PATH, body(217, 21, EVENT_ID)));
        assertEquals(before + 1, SkierServlet.nacks.get());
    }

    @Test
    void brokerDownReturns503WithoutPublishing() throws Exception {
        broker.refuseConnections.set(true);
        broker.dropConnection(0);
        assertEquals(503, post(PATH, body(217, 21, EVENT_ID)));
        assertTrue(broker.published.isEmpty());
    }

    @Test
    void overTheRateLimitReturns429WithoutPublishing() throws Exception {
        long before = SkierServlet.rateLimited.get();
        servlet.configureRateLimit(new TokenBucket(2, () -> 0L)); // 2 tokens, clock never moves
        assertEquals(201, post(PATH, body(217, 21, EVENT_ID)));
        assertEquals(201, post(PATH, body(217, 21, EVENT_ID)));
        assertEquals(429, post(PATH, body(217, 21, EVENT_ID)));
        assertEquals(2, broker.published.size(), "the rejected swipe never reached RabbitMQ");
        assertEquals(before + 1, SkierServlet.rateLimited.get());
    }

    @Test
    void invalidRequestsReturn400AndPublishNothing() throws Exception {
        assertEquals(400, post("/3/seasons/2026/days/1", body(217, 21, EVENT_ID)));
        assertEquals(400, post("/11/seasons/2026/days/1/skiers/123", body(217, 21, EVENT_ID)));
        assertEquals(400, post("/3/seasons/2026/days/367/skiers/123", body(217, 21, EVENT_ID))); // day_id is a smallint
        assertEquals(400, post(PATH, body(217, 41, EVENT_ID)));
        assertEquals(400, post(PATH, body(0, 21, EVENT_ID)));
        assertEquals(400, post(PATH, "{\"time\":217,\"liftID\":21}"));
        assertEquals(400, post(PATH, body(217, 21, "not-a-uuid")));
        assertEquals(400, post(PATH, "{not json"));
        assertTrue(broker.published.isEmpty());
    }

    // ---- fake servlet objects ----

    private static String body(int time, int liftID, String eventId) {
        return "{\"time\":" + time + ",\"liftID\":" + liftID + ",\"eventId\":\"" + eventId + "\"}";
    }

    /** Returns the HTTP status. */
    private int post(String pathInfo, String body) throws Exception {
        HttpServletRequest req = (HttpServletRequest) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[]{HttpServletRequest.class},
                (proxy, m, args) -> {
                    switch (m.getName()) {
                        case "getPathInfo": return pathInfo;
                        case "getReader": return new BufferedReader(new StringReader(body));
                        default: return null;
                    }
                });
        PrintWriter writer = new PrintWriter(new StringWriter());
        AtomicInteger status = new AtomicInteger(200);
        HttpServletResponse res = (HttpServletResponse) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[]{HttpServletResponse.class},
                (proxy, m, args) -> {
                    switch (m.getName()) {
                        case "setStatus": status.set((Integer) args[0]); return null;
                        case "getWriter": return writer;
                        default: return null;
                    }
                });
        servlet.doPost(req, res);
        return status.get();
    }
}
