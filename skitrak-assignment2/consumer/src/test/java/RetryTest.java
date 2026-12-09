import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class RetryTest {

    @Test
    void badMessageGoesToDlqWithoutRetry() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        boolean ack = ConsumerApp.processWithRetry(3, "x", (r, b) -> {
            calls.incrementAndGet();
            throw new IllegalArgumentException("missing eventId");
        });
        assertFalse(ack);
        assertEquals(1, calls.get());
    }

    @Test
    void realProcessRejectsUnparseableJsonWithoutRetry() throws Exception {
        long before = ConsumerApp.retries.get();
        assertFalse(ConsumerApp.processWithRetry(3, "not json", ConsumerApp::process));
        assertEquals(before, ConsumerApp.retries.get());
    }

    @Test
    void temporaryFailureIsRetriedThenAcked() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        boolean ack = ConsumerApp.processWithRetry(3, "x", (r, b) -> {
            if (calls.incrementAndGet() < 3) throw new IllegalStateException("flaky");
        });
        assertTrue(ack);
        assertEquals(3, calls.get());
    }

    @Test
    void persistentFailureGoesToDlqAfterThreeRetries() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        long start = System.currentTimeMillis();
        boolean ack = ConsumerApp.processWithRetry(3, "x", (r, b) -> {
            calls.incrementAndGet();
            throw new IllegalStateException("always");
        });
        assertFalse(ack);
        assertEquals(4, calls.get(), "first try + 3 retries");
        assertTrue(System.currentTimeMillis() - start >= 350, "waited 50 + 100 + 200 ms");
    }
}
