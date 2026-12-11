import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class ResortWriterTest {

    private final List<String> events = new CopyOnWriteArrayList<>();

    private static Swipe swipe() {
        return swipe(200);
    }

    private static Swipe swipe(int vertical) {
        return new Swipe(UUID.randomUUID().toString(), 42, 3, 1, 5, vertical, "2026-12-06T10:00:00Z");
    }

    /** A writer that records commits, acks and dead-letters into events. */
    private ResortWriter writer(int batchSize, long intervalMs, SwipeStore store) {
        return new ResortWriter(3, batchSize, intervalMs, store, new CircuitBreaker(5, 10_000),
                tag -> events.add("ack " + tag),
                tag -> events.add("dlq " + tag));
    }

    /** A store that rejects any batch containing a swipe with vertical -1, like Postgres would for bad data. */
    private SwipeStore rejectsBadRows() {
        return batch -> {
            for (Swipe s : batch) {
                if (s.vertical == -1) throw new SQLException("value out of range", "22003");
            }
            events.add("commit " + batch.size());
        };
    }

    @Test
    void fullBatchIsWrittenThenAckedUpToItsLastTag() throws Exception {
        ResortWriter w = writer(3, 10_000, batch -> events.add("commit " + batch.size()));
        for (long tag = 1; tag <= 5; tag++) w.add(swipe(), tag);

        w.flushOnce(); // full at 3: does not wait for the 10 s interval
        assertEquals(List.of("commit 3", "ack 3"), events);
        assertEquals(2, w.buffered(), "tags 4 and 5 wait for the next batch");
    }

    @Test
    void partialBatchIsWrittenWhenTheIntervalIsUp() throws Exception {
        ResortWriter w = writer(100, 50, batch -> events.add("commit " + batch.size()));
        w.add(swipe(), 1);
        w.add(swipe(), 2);
        w.flushOnce();
        assertEquals(List.of("commit 2", "ack 2"), events);
    }

    @Test
    void temporaryFailureIsRetriedAndAckedOnlyAfterItCommits() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        ResortWriter w = writer(1, 50, batch -> {
            if (attempts.incrementAndGet() < 3) throw new SQLException("connection refused", "08001");
            events.add("commit");
        });
        w.add(swipe(), 7);
        w.flushOnce(); // two failures (100 + 200 ms backoff), then success
        assertEquals(3, attempts.get());
        assertEquals(List.of("commit", "ack 7"), events);
    }

    @Test
    void badRowGoesToDlqAndGoodRowsAreStillWritten() throws Exception {
        ResortWriter w = writer(3, 10_000, rejectsBadRows());
        w.add(swipe(), 1);
        w.add(swipe(-1), 2);
        w.add(swipe(), 3);

        w.flushOnce(); // batch rejected, then written row by row
        assertEquals(List.of("commit 1", "dlq 2", "commit 1", "ack 3"), events);
    }

    @Test
    void batchWhereEveryRowIsBadIsNotAcked() throws Exception {
        ResortWriter w = writer(2, 10_000, rejectsBadRows());
        w.add(swipe(-1), 1);
        w.add(swipe(-1), 2);

        w.flushOnce();
        assertEquals(List.of("dlq 1", "dlq 2"), events, "both nacked, no ack");
    }

    @Test
    void onlyDataErrorsArePermanent() {
        assertTrue(ResortWriter.isPermanent(new SQLException("x", "22003")));  // value out of range
        assertTrue(ResortWriter.isPermanent(new SQLException("x", "23502")));  // not null violation
        assertFalse(ResortWriter.isPermanent(new SQLException("x", "08006"))); // connection failure
        assertFalse(ResortWriter.isPermanent(new SQLException("x", "57P01"))); // admin shutdown
        assertFalse(ResortWriter.isPermanent(new SQLException("x")));          // no code
        assertFalse(ResortWriter.isPermanent(new RuntimeException("x")));
    }

    @Test
    void onlySuccessfulInsertsAreTimed() throws Exception {
        ResortWriter.writeMicros.clear();
        AtomicInteger attempts = new AtomicInteger();
        ResortWriter w = writer(1, 50, batch -> {
            if (attempts.incrementAndGet() == 1) throw new SQLException("connection refused", "08001");
            Thread.sleep(20);
        });
        w.add(swipe(), 1);
        w.flushOnce(); // one failure (not timed), then a 20 ms success

        assertEquals(1, ResortWriter.writeMicros.size());
        assertTrue(ResortWriter.writeMicros.peek() >= 20_000, "at least 20 ms");
    }

    @Test
    void writeLatencySummaryShowsPercentilesAndStartsANewWindow() {
        ResortWriter.writeMicros.clear();
        for (long ms = 1; ms <= 100; ms++) ResortWriter.writeMicros.add(ms * 1_000);

        assertEquals("write p50=50.0ms p95=95.0ms p99=99.0ms (100 inserts)", ConsumerApp.writeLatencySummary());
        assertEquals("write=n/a", ConsumerApp.writeLatencySummary());
    }
}
