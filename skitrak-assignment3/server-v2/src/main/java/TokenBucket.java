import java.util.function.LongSupplier;

/**
 * Rate limiter for swipe POSTs on one server: refills ratePerSecond tokens per second and holds
 * at most one second's worth, so short bursts get through. One token per request.
 */
final class TokenBucket {

    private final double ratePerSecond;
    private final double capacity;
    private final LongSupplier nanoClock;

    private double tokens;
    private long lastRefill;

    TokenBucket(double ratePerSecond) {
        this(ratePerSecond, System::nanoTime);
    }

    /** The clock is a parameter so tests don't have to sleep. */
    TokenBucket(double ratePerSecond, LongSupplier nanoClock) {
        this.ratePerSecond = ratePerSecond;
        this.capacity = ratePerSecond; // 1 s of burst
        this.nanoClock = nanoClock;
        this.tokens = capacity;
        this.lastRefill = nanoClock.getAsLong();
    }

    /** Takes one token if there is one. False means: over the limit, reject the request. */
    synchronized boolean tryAcquire() {
        long now = nanoClock.getAsLong();
        tokens = Math.min(capacity, tokens + (now - lastRefill) / 1e9 * ratePerSecond);
        lastRefill = now;
        if (tokens < 1) return false;
        tokens -= 1;
        return true;
    }
}
