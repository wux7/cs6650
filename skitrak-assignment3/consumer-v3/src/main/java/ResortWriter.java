import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * One resort's write-behind writer: a queue plus the one thread that drains it.
 *
 * The resort's consumer callback adds each swipe with its delivery tag and does not ack it.
 * The writer thread collects a batch (until BATCH_SIZE swipes, or FLUSH_INTERVAL_MS after the
 * batch's first swipe), writes it to the DB, and only after the commit acks the whole batch
 * with basicAck(lastTag, multiple=true).
 *
 * Why multiple=true is safe: one thread per resort writes and acks, so this resort's batches
 * are committed and acked in delivery order. When a batch is acked, every earlier one has
 * already committed.
 *
 * Two kinds of failed write:
 * - Temporary (database down, connection lost, ...): retried with backoff and never acked;
 *   meanwhile the swipes wait in RabbitMQ. All writers share one CircuitBreaker: while it is
 *   open, no writer calls the database.
 * - Permanent (the database rejects the data itself): the batch is written again one row at a
 *   time, and each row that still fails is nacked to the dead-letter queue (skitrak.dlq).
 */
final class ResortWriter implements Runnable {

    /** Acks every unacked message on the resort's channel up to and including the tag. */
    interface Acker {
        void ackUpTo(long deliveryTag) throws Exception;
    }

    /** Sends one message to the dead-letter queue: basicNack(tag, multiple=false, requeue=false). */
    interface DeadLetterer {
        void deadLetter(long deliveryTag) throws Exception;
    }

    private static final class Entry {
        final Swipe swipe;
        final long tag;

        Entry(Swipe swipe, long tag) {
            this.swipe = swipe;
            this.tag = tag;
        }
    }

    static final long FIRST_BACKOFF_MS = 100;
    static final long MAX_BACKOFF_MS = 5_000;
    /** How often a writer checks whether an open breaker lets it try again. */
    static final long BREAKER_CHECK_MS = 200;

    // counters for all resorts, shown by /health and the progress log
    static final AtomicLong rowsWritten = new AtomicLong();
    static final AtomicLong batchesWritten = new AtomicLong();
    static final AtomicLong writeRetries = new AtomicLong();
    static final AtomicLong ackFailures = new AtomicLong();
    static final AtomicLong deadLettered = new AtomicLong();
    /** Time of each successful insert in microseconds, until the 10 s log line drains them. */
    static final ConcurrentLinkedQueue<Long> writeMicros = new ConcurrentLinkedQueue<>();

    private final int resort;
    private final int batchSize;
    private final long flushIntervalMs;
    private final SwipeStore store;
    private final CircuitBreaker breaker;
    private final Acker acker;
    private final DeadLetterer dlq;
    private final BlockingQueue<Entry> queue = new LinkedBlockingQueue<>();

    ResortWriter(int resort, int batchSize, long flushIntervalMs, SwipeStore store, CircuitBreaker breaker,
                 Acker acker, DeadLetterer dlq) {
        this.resort = resort;
        this.batchSize = batchSize;
        this.flushIntervalMs = flushIntervalMs;
        this.store = store;
        this.breaker = breaker;
        this.acker = acker;
        this.dlq = dlq;
    }

    /** Consumer callback thread. */
    void add(Swipe swipe, long deliveryTag) {
        queue.add(new Entry(swipe, deliveryTag));
    }

    /** Swipes waiting for a batch: in memory, not yet in the DB, not yet acked. */
    int buffered() {
        return queue.size();
    }

    /** The writer thread. Interrupt it to stop; a batch it was writing is not acked and gets redelivered. */
    @Override
    public void run() {
        try {
            while (true) {
                flushOnce();
            }
        } catch (InterruptedException e) {
            // shutting down
        }
    }

    /** Waits for one batch, writes it, then acks it. */
    void flushOnce() throws InterruptedException {
        List<Entry> batch = nextBatch();
        List<Swipe> rows = new ArrayList<>(batch.size());
        for (Entry e : batch) rows.add(e.swipe);

        long lastGoodTag = -1;
        if (write(rows)) {
            lastGoodTag = batch.get(batch.size() - 1).tag;
        } else {
            // The database rejected something in the batch. Write each row alone, so one bad
            // swipe doesn't send the good ones to the dead-letter queue.
            for (Entry e : batch) {
                if (write(List.of(e.swipe))) {
                    lastGoodTag = e.tag;
                } else {
                    deadLetter(e);
                }
            }
        }
        batchesWritten.incrementAndGet();
        // Acks every row of the batch that is still unacked: the dead-lettered ones were already nacked.
        if (lastGoodTag >= 0) ack(lastGoodTag);
    }

    /** Blocks for the first swipe, then collects until the batch is full or the interval is up. */
    private List<Entry> nextBatch() throws InterruptedException {
        List<Entry> batch = new ArrayList<>();
        batch.add(queue.take());
        long deadline = System.currentTimeMillis() + flushIntervalMs;
        while (batch.size() < batchSize) {
            Entry e = queue.poll(deadline - System.currentTimeMillis(), TimeUnit.MILLISECONDS);
            if (e == null) break; // interval is up
            batch.add(e);
        }
        return batch;
    }

    /**
     * Writes the rows. Returns true once they commit, false if the database rejects the data
     * (a permanent error). Temporary errors are retried with backoff, through the breaker.
     */
    private boolean write(List<Swipe> rows) throws InterruptedException {
        long backoff = FIRST_BACKOFF_MS;
        while (true) {
            if (!breaker.allow()) {
                Thread.sleep(BREAKER_CHECK_MS); // open: don't touch the database, keep the batch unacked
                continue;
            }
            try {
                long t0 = System.nanoTime();
                store.insert(rows);
                writeMicros.add((System.nanoTime() - t0) / 1_000);
                breaker.onSuccess();
                rowsWritten.addAndGet(rows.size());
                return true;
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                if (isPermanent(e)) {
                    breaker.onSuccess(); // the database answered, so it is up
                    return false;
                }
                breaker.onFailure();
                writeRetries.incrementAndGet();
                System.err.println("resort " + resort + ": write of " + rows.size() + " swipes failed, retry in "
                        + backoff + " ms: " + e.getMessage());
                Thread.sleep(backoff);
                backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
            }
        }
    }

    /**
     * Postgres error classes 22 (data exception, e.g. a value out of range) and 23 (constraint
     * violation) mean the data itself is wrong: retrying would fail the same way. Everything
     * else (connection lost, shutdown, out of resources, deadlock, ...) is treated as temporary.
     */
    static boolean isPermanent(Exception e) {
        if (!(e instanceof SQLException)) return false;
        String state = ((SQLException) e).getSQLState();
        return state != null && (state.startsWith("22") || state.startsWith("23"));
    }

    private void deadLetter(Entry e) {
        try {
            dlq.deadLetter(e.tag);
            deadLettered.incrementAndGet();
            System.err.println("resort " + resort + ": database rejected swipe " + e.swipe.eventId + ", sent to DLQ");
        } catch (Exception ex) {
            // not acked either, so the broker redelivers it and it is tried again
            ackFailures.incrementAndGet();
            System.err.println("resort " + resort + ": nack of " + e.tag + " failed: " + ex.getMessage());
        }
    }

    /**
     * The batch has committed. If the ack fails (the channel closed), the broker redelivers these
     * messages and the DB skips them as duplicates, so nothing is lost or counted twice.
     */
    private void ack(long tag) {
        try {
            acker.ackUpTo(tag);
        } catch (Exception e) {
            ackFailures.incrementAndGet();
            System.err.println("resort " + resort + ": ack up to " + tag + " failed, will be redelivered: " + e.getMessage());
        }
    }
}
