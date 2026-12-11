import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class CircuitBreakerTest {

    private final AtomicLong now = new AtomicLong(1_000);
    private final CircuitBreaker b = new CircuitBreaker(5, 10_000, now::get);

    private void fail(int times) {
        for (int i = 0; i < times; i++) b.onFailure();
    }

    @Test
    void opensAfterFiveFailuresInARow() {
        fail(4);
        assertEquals(CircuitBreaker.State.CLOSED, b.state());
        fail(1);
        assertEquals(CircuitBreaker.State.OPEN, b.state());
        assertFalse(b.allow());
    }

    @Test
    void successResetsTheCount() {
        fail(4);
        b.onSuccess();
        fail(4);
        assertEquals(CircuitBreaker.State.CLOSED, b.state());
    }

    @Test
    void afterTenSecondsOnlyOneTestWriteIsAllowed() {
        fail(5);
        now.addAndGet(9_999);
        assertFalse(b.allow(), "still waiting");
        now.addAndGet(1);
        assertTrue(b.allow(), "the test write");
        assertFalse(b.allow(), "other writers wait for the test result");
        assertEquals(CircuitBreaker.State.HALF_OPEN, b.state());
    }

    @Test
    void testWriteSuccessCloses() {
        fail(5);
        now.addAndGet(10_000);
        assertTrue(b.allow());
        b.onSuccess();
        assertEquals(CircuitBreaker.State.CLOSED, b.state());
        assertTrue(b.allow());
    }

    @Test
    void testWriteFailureOpensForAnotherTenSeconds() {
        fail(5);
        now.addAndGet(10_000);
        assertTrue(b.allow());
        b.onFailure();
        assertEquals(CircuitBreaker.State.OPEN, b.state());
        now.addAndGet(9_999);
        assertFalse(b.allow());
        now.addAndGet(1);
        assertTrue(b.allow());
    }
}
