import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

class LagTest {

    @BeforeEach
    void reset() {
        ConsumerApp.skierVertical.clear();
        ConsumerApp.initState();
        ConsumerApp.lagSummary(); // empty the window
    }

    private static String swipe(String eventId, Instant publishedAt) {
        return "{\"eventId\":\"" + eventId + "\",\"resortID\":\"3\",\"dayID\":\"1\",\"skierID\":\"7\","
                + "\"liftID\":\"5\",\"vertical\":200,\"time\":217,\"timestamp\":\"" + publishedAt + "\",\"serverId\":\"i-1\"}";
    }

    @Test
    void summaryHasMeanP95P99AndStartsANewWindow() {
        // timestamp taken right before each call, so the lag is ms plus only that call's own time
        for (int ms = 1; ms <= 100; ms++) {
            ConsumerApp.process(3, swipe(UUID.randomUUID().toString(), Instant.now().minusMillis(ms)));
        }
        String s = ConsumerApp.lagSummary();
        Matcher m = Pattern.compile("lag mean=([\\d.]+)ms p95=(\\d+)ms p99=(\\d+)ms").matcher(s);
        assertTrue(m.matches(), s);
        double mean = Double.parseDouble(m.group(1));
        long p95 = Long.parseLong(m.group(2));
        long p99 = Long.parseLong(m.group(3));
        // lags are 1..100 ms plus a little processing time
        assertTrue(mean >= 50 && mean < 65, s);
        assertTrue(p95 >= 95 && p95 < 110, s);
        assertTrue(p99 >= p95 && p99 < 115, s);

        assertEquals("lag=n/a", ConsumerApp.lagSummary(), "window was reset");
    }

    @Test
    void duplicatesAreNotSampled() {
        String id = UUID.randomUUID().toString();
        ConsumerApp.process(3, swipe(id, Instant.now()));
        ConsumerApp.process(3, swipe(id, Instant.now().minusSeconds(60))); // redelivery
        String s = ConsumerApp.lagSummary();
        assertTrue(s.contains("p99=") && !s.contains("p99=6"), s); // the 60 s sample is not there
    }
}
