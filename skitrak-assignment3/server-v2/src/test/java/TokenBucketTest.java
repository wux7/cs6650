import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class TokenBucketTest {

    private final AtomicLong nanos = new AtomicLong();
    private final TokenBucket bucket = new TokenBucket(100, nanos::get);

    @Test
    void allowsOneSecondOfBurstThenRejects() {
        for (int i = 0; i < 100; i++) assertTrue(bucket.tryAcquire(), "request " + i);
        assertFalse(bucket.tryAcquire());
    }

    @Test
    void refillsAtTheRate() {
        for (int i = 0; i < 100; i++) bucket.tryAcquire();
        nanos.addAndGet(50_000_000); // 50 ms at 100/s = 5 tokens
        for (int i = 0; i < 5; i++) assertTrue(bucket.tryAcquire());
        assertFalse(bucket.tryAcquire());
    }

    @Test
    void neverHoldsMoreThanOneSecondOfTokens() {
        nanos.addAndGet(60_000_000_000L); // idle for a minute
        for (int i = 0; i < 100; i++) assertTrue(bucket.tryAcquire());
        assertFalse(bucket.tryAcquire());
    }
}
