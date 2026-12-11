import java.util.function.LongSupplier;

/**
 * One breaker for the database, shared by all resort writers.
 *
 * CLOSED:    writes go through. After FAILURES_TO_OPEN failed writes in a row, it opens.
 * OPEN:      no writes for OPEN_MS. Swipes stay unacked and wait in RabbitMQ.
 * HALF_OPEN: after OPEN_MS, exactly one writer gets to try (the test write).
 *            Success closes the breaker; failure opens it for another OPEN_MS.
 */
final class CircuitBreaker {

    enum State { CLOSED, OPEN, HALF_OPEN }

    private final int failuresToOpen;
    private final long openMs;
    private final LongSupplier clock;

    private State state = State.CLOSED;
    private int failuresInARow;
    private long openedAt;

    CircuitBreaker(int failuresToOpen, long openMs) {
        this(failuresToOpen, openMs, System::currentTimeMillis);
    }

    /** The clock is a parameter so tests don't have to sleep 10 s. */
    CircuitBreaker(int failuresToOpen, long openMs, LongSupplier clock) {
        this.failuresToOpen = failuresToOpen;
        this.openMs = openMs;
        this.clock = clock;
    }

    /** True if the caller may write now. When the wait is over, only the first caller gets true. */
    synchronized boolean allow() {
        if (state == State.CLOSED) return true;
        if (state == State.OPEN && clock.getAsLong() - openedAt >= openMs) {
            state = State.HALF_OPEN; // this caller makes the test write; everyone else keeps waiting
            System.err.println("db breaker HALF_OPEN: trying one test write");
            return true;
        }
        return false;
    }

    synchronized void onSuccess() {
        if (state != State.CLOSED) System.err.println("db breaker CLOSED: database is back");
        state = State.CLOSED;
        failuresInARow = 0;
    }

    synchronized void onFailure() {
        if (state == State.OPEN) return; // a write that started before it opened: already counted as down
        if (state == State.HALF_OPEN || ++failuresInARow >= failuresToOpen) {
            state = State.OPEN;
            openedAt = clock.getAsLong();
            failuresInARow = 0;
            System.err.println("db breaker OPEN: no writes for " + openMs / 1000 + " s");
        }
    }

    synchronized State state() {
        return state;
    }
}
