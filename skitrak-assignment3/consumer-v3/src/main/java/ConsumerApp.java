import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

/**
 * Consumer: one channel and one consumer per resort queue. Aggregates each skier's vertical,
 * keeps each resort's top 10, and broadcasts leaderboard snapshots to leaderboard.fanout.
 *
 * The client library runs a channel's callbacks one at a time, in delivery order, so each
 * resort's swipes are handled by one thread at a time. CONSUMER_THREADS sizes the callback
 * pool; 10 lets every resort run in parallel.
 *
 * Write-behind (A3): the callback updates the in-memory leaderboard at once, then hands the
 * swipe to its resort's ResortWriter WITHOUT acking. Each resort has one writer thread: it
 * writes a batch when it reaches BATCH_SIZE or FLUSH_INTERVAL_MS after the batch's first swipe,
 * and acks the batch only after the DB commit. A crash before the commit loses nothing: the
 * messages are still unacked and the broker redelivers them.
 *
 * Prefetch caps the unacked messages per channel, so it also caps the buffer. It defaults to
 * 2 x BATCH_SIZE so the next batch can fill while the previous one is being written.
 *
 * Environment variables: RABBIT_HOST (required), RABBIT_USER, RABBIT_PASS,
 * DB_URL (required, e.g. jdbc:postgresql://host:5432/skitrak), DB_USER, DB_PASS,
 * BATCH_SIZE (default 500), FLUSH_INTERVAL_MS (default 500), PREFETCH (default 2 x BATCH_SIZE),
 * CONSUMER_THREADS (default 10), HEALTH_PORT (default 8081).
 *
 * Health: GET /health on HEALTH_PORT. The process exits with an error if the connection stays down
 * for over 10 minutes or the broker cancels a consumer; systemd restarts it (deployment/skitrak-consumer.service).
 *
 * Reconnection uses the client library's automatic recovery (on by default), which reopens
 * the channels, restores prefetch and restarts the consumers. Unacked messages are redelivered.
 */
public class ConsumerApp {

    static final String EXCHANGE = "skitrak.exchange";
    static final String FANOUT = "leaderboard.fanout";
    static final int NUM_RESORTS = 10;
    static final long BROADCAST_INTERVAL_MS = 200;
    static final int REPUBLISH_EVERY_TICKS = 25; // 25 x 200 ms = 5 s
    /** How long automatic recovery may try before we restart the whole process. */
    static final long MAX_DOWN_MS = 600_000; // 10 min: a restart loses all totals, so give recovery plenty of time

    // ---- aggregation state (each resort's part is written only by that resort's thread) ----

    /** key: resort:day:skier -> total vertical. */
    static final ConcurrentHashMap<String, Long> skierVertical = new ConcurrentHashMap<>();
    /** eventIds already counted, one per resort. */
    private static final SeenIds[] seen = new SeenIds[NUM_RESORTS + 1];
    /** key: resort:day -> top 10. */
    static final ConcurrentHashMap<String, TopN> resortLeaderboards = new ConcurrentHashMap<>();
    /** Handoff to the broadcaster, by resort: the newest board not yet published, and the newest board overall. */
    private static final ConcurrentHashMap<Integer, Board> pending = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<Integer, Board> latest = new ConcurrentHashMap<>();

    /** One breaker for the database, shared by all writers: opens after 5 failed writes in a row, waits 10 s. */
    static final CircuitBreaker breaker = new CircuitBreaker(5, 10_000);

    /**
     * Is this eventId already in the database? Asked only for redelivered swipes. main sets it to a
     * DB lookup; tests set their own.
     */
    static Predicate<String> savedInDb = eventId -> false;

    /** Write-behind writer of each resort, indexed by resort. Set up in main. */
    private static final ResortWriter[] writers = new ResortWriter[NUM_RESORTS + 1];

    // ---- metrics and health ----

    /**
     * Consumer lag of each counted swipe in the current 10 s window: time from the ingest server's
     * timestamp to this consumer receiving it. Two machines' clocks, so it is only as accurate as
     * their sync (check `chronyc tracking` on both).
     */
    private static final ConcurrentLinkedQueue<Long> lagSamples = new ConcurrentLinkedQueue<>();
    /** Set by any thread that finds the consumer can't continue; the main thread then exits. */
    private static volatile String fatalReason;

    static final AtomicLong swipesProcessed = new AtomicLong();
    /** Redelivered or retried swipes that were skipped. Compare with the servers' confirmTimeouts. */
    static final AtomicLong duplicates = new AtomicLong();
    static final AtomicLong failed = new AtomicLong();
    /** Should stay 0: counts times two threads were inside the same resort's callback at once. */
    static final AtomicLong orderingViolations = new AtomicLong();
    private static final AtomicInteger[] inFlight = new AtomicInteger[NUM_RESORTS + 1];

    public static void main(String[] args) throws Exception {
        int threads = intEnv("CONSUMER_THREADS", 10);
        int batchSize = intEnv("BATCH_SIZE", 500);
        int flushIntervalMs = intEnv("FLUSH_INTERVAL_MS", 500);
        int prefetch = intEnv("PREFETCH", 2 * batchSize);
        if (prefetch < batchSize) {
            // the writer never sees more than prefetch unacked swipes, so a batch could never fill
            throw new IllegalStateException("PREFETCH (" + prefetch + ") must be at least BATCH_SIZE (" + batchSize + ")");
        }

        // One connection per resort writer, plus 2 for redelivery checks.
        PgSwipeStore store = new PgSwipeStore(requiredEnv("DB_URL"),
                System.getenv().getOrDefault("DB_USER", "skitrak"),
                System.getenv().getOrDefault("DB_PASS", ""), NUM_RESORTS + 2);
        List<Thread> writerThreads = new ArrayList<>();

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(requiredEnv("RABBIT_HOST"));
        factory.setUsername(System.getenv().getOrDefault("RABBIT_USER", "guest"));
        factory.setPassword(System.getenv().getOrDefault("RABBIT_PASS", "guest"));
        factory.setRequestedHeartbeat(15);

        ExecutorService callbackPool = Executors.newFixedThreadPool(threads);
        Connection conn = factory.newConnection(callbackPool, "skitrak-consumer");

        try (Channel setup = conn.createChannel()) {
            declareQueues(setup);
        }

        initState();

        // Rebuild the leaderboard from the database BEFORE consuming, so new swipes add to the
        // saved totals instead of starting from 0. If the database is down, this throws and the
        // process exits; systemd restarts it rather than serving an empty leaderboard.
        long rebuildStart = System.currentTimeMillis();
        long rows = store.loadTotals(ConsumerApp::loadTotal);
        System.err.println("rebuilt " + rows + " skier totals from the database in "
                + (System.currentTimeMillis() - rebuildStart) + " ms");

        savedInDb = eventId -> {
            try {
                return store.exists(eventId);
            } catch (Exception e) {
                // can't tell: count it in memory; the database still skips it if it was saved
                System.err.println("redelivery check failed for " + eventId + ": " + e.getMessage());
                return false;
            }
        };

        for (int r = 1; r <= NUM_RESORTS; r++) {
            Channel ch = conn.createChannel();
            ch.basicQos(prefetch);
            writers[r] = new ResortWriter(r, batchSize, flushIntervalMs, store, breaker,
                    tag -> ch.basicAck(tag, true),
                    tag -> ch.basicNack(tag, false, false)); // not requeued: dead-lettered to skitrak.dlq
            Thread t = new Thread(writers[r], "db-writer-" + r);
            t.start();
            writerThreads.add(t);
            String queue = "resort." + r;
            ch.basicConsume(queue, false, onSwipe(ch, r),
                    tag -> fatalReason = "broker cancelled the consumer on " + queue);
        }
        System.err.println("consuming " + NUM_RESORTS + " resort queues, threads=" + threads + ", prefetch=" + prefetch
                + ", batchSize=" + batchSize + ", flushIntervalMs=" + flushIntervalMs);

        // Statistics pool: periodic aggregate-and-publish work, off the per-swipe path. Two tasks:
        // the leaderboard broadcast (200 ms) and the metrics log (10 s). A fixed-rate task never
        // overlaps itself, so the broadcast channel is still used by one task at a time.
        ScheduledExecutorService stats = Executors.newScheduledThreadPool(2, r -> new Thread(r, "stats"));

        // Broadcast: snapshots are fire-and-forget (no confirms, not persistent): a lost one is
        // replaced by the next publish or the 5 s republish.
        Channel broadcast = conn.createChannel();
        broadcast.exchangeDeclare(FANOUT, BuiltinExchangeType.FANOUT, true); // must match the servers
        AtomicLong ticks = new AtomicLong();
        stats.scheduleAtFixedRate(() -> {
            boolean republish = ticks.incrementAndGet() % REPUBLISH_EVERY_TICKS == 0;
            for (String json : snapshotsToPublish(republish)) {
                try {
                    broadcast.basicPublish(FANOUT, "", null, json.getBytes(StandardCharsets.UTF_8));
                } catch (Exception e) {
                    System.err.println("broadcast failed: " + e.getMessage());
                }
            }
        }, BROADCAST_INTERVAL_MS, BROADCAST_INTERVAL_MS, TimeUnit.MILLISECONDS);

        // Metrics: progress, lag percentiles and DB counters every 10 s.
        AtomicLong last = new AtomicLong();
        stats.scheduleAtFixedRate(() -> {
            long now = swipesProcessed.get();
            System.err.printf("processed=%d (%.0f/s) %s %s duplicates=%d failed=%d orderingViolations=%d"
                            + " dbRows=%d dbBatches=%d buffered=%d dbRetries=%d ackFailures=%d breaker=%s"
                            + " dbDeadLettered=%d %s%n",
                    now, (now - last.getAndSet(now)) / 10.0, lagSummary(), writeLatencySummary(),
                    duplicates.get(), failed.get(),
                    orderingViolations.get(), ResortWriter.rowsWritten.get(), ResortWriter.batchesWritten.get(),
                    totalBuffered(), ResortWriter.writeRetries.get(), ResortWriter.ackFailures.get(), breaker.state(),
                    ResortWriter.deadLettered.get(), store.poolStats());
        }, 10, 10, TimeUnit.SECONDS);

        // Shutdown: buffered swipes are not flushed. They are unacked, so the broker redelivers them
        // to the next consumer, and the DB skips any that were already written.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stats.shutdown();
            writerThreads.forEach(Thread::interrupt);
            try {
                conn.close(5000);
            } catch (Exception ignored) {
                // shutting down
            }
            callbackPool.shutdown();
            store.close();
        }));

        // GET /health: 200 while connected, 503 otherwise, with the counters. For the monitoring script.
        HttpServer health = HttpServer.create(new InetSocketAddress(intEnv("HEALTH_PORT", 8081)), 0);
        health.createContext("/health", exchange -> {
            boolean up = conn.isOpen();
            byte[] body = healthJson(up).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(up ? 200 : 503, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        health.start();

        // Main thread: check health every 10 s. When unhealthy, exit with an
        // error so systemd (Restart=always) starts a fresh process.
        long downSince = 0;
        while (true) {
            TimeUnit.SECONDS.sleep(10);
            if (conn.isOpen()) {
                downSince = 0;
            } else if (downSince == 0) {
                downSince = System.currentTimeMillis();
            } else if (System.currentTimeMillis() - downSince > MAX_DOWN_MS) {
                fatalReason = "RabbitMQ connection down for over " + MAX_DOWN_MS / 1000 + " s";
            }
            if (fatalReason != null) {
                System.err.println("unhealthy, exiting for restart: " + fatalReason);
                System.exit(1);
            }
        }
    }

    static String healthJson(boolean connected) {
        return "{\"status\":\"" + (connected ? "UP" : "DOWN") + "\""
                + ",\"connected\":" + connected
                + ",\"processed\":" + swipesProcessed.get()
                + ",\"duplicates\":" + duplicates.get()
                + ",\"failed\":" + failed.get()
                + ",\"orderingViolations\":" + orderingViolations.get()
                + ",\"dbRows\":" + ResortWriter.rowsWritten.get()
                + ",\"dbBatches\":" + ResortWriter.batchesWritten.get()
                + ",\"buffered\":" + totalBuffered()
                + ",\"dbRetries\":" + ResortWriter.writeRetries.get()
                + ",\"ackFailures\":" + ResortWriter.ackFailures.get()
                + ",\"dbDeadLettered\":" + ResortWriter.deadLettered.get()
                + ",\"breaker\":\"" + breaker.state() + "\"}";
    }

    /** Swipes in all resorts' buffers: written to memory, not yet to the DB, not yet acked. */
    static int totalBuffered() {
        int n = 0;
        for (int r = 1; r <= NUM_RESORTS; r++) {
            if (writers[r] != null) n += writers[r].buffered();
        }
        return n;
    }

    /**
     * Runs on the callback pool, never concurrently for the same channel. A valid swipe is NOT
     * acked here: it goes to the resort's writer, which acks it after the DB commit.
     * A bad message is nacked here at once; every later swipe of this resort is queued after
     * this nack was sent, so the writer's later multiple=true ack never covers it twice.
     */
    private static DeliverCallback onSwipe(Channel ch, int resort) {
        return (consumerTag, delivery) -> {
            long tag = delivery.getEnvelope().getDeliveryTag();
            if (inFlight[resort].incrementAndGet() > 1) orderingViolations.incrementAndGet();
            try {
                String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
                Swipe swipe;
                try {
                    swipe = process(resort, body, delivery.getEnvelope().isRedeliver());
                } catch (IllegalArgumentException e) {
                    // a bad message: retrying would fail the same way
                    System.err.println("resort " + resort + ": bad message, to DLQ: " + e.getMessage());
                    failed.incrementAndGet();
                    ch.basicNack(tag, false, false); // not requeued: dead-lettered to skitrak.dlq
                    return;
                }
                writers[resort].add(swipe, tag);
            } finally {
                inFlight[resort].decrementAndGet();
            }
        };
    }

    static void initState() {
        for (int r = 1; r <= NUM_RESORTS; r++) {
            inFlight[r] = new AtomicInteger();
            seen[r] = new SeenIds();
        }
        pending.clear();
        latest.clear();
        resortLeaderboards.clear();
    }

    /**
     * One swipe, in this order:
     * 1. parse and validate: the only step that can throw, and nothing has changed yet
     * 2. duplicate check: skip the in-memory update if the eventId was seen since startup, or if the
     *    broker marked it redelivered and it is already in the database (saved before a crash, so
     *    the startup rebuild already counted it)
     * 3. record the id, add the vertical, update the top-N: in-memory only, cannot fail halfway
     * 4. if the top-N changed, hand a copy to the broadcaster (it publishes at most every 200 ms)
     *
     * Returns the swipe for the DB buffer, duplicates included. A redelivered swipe may be one whose
     * first write never committed (the channel closed before its ack), so it must still be written;
     * the DB's ON CONFLICT (event_id) DO NOTHING skips it if it was.
     */
    static Swipe process(int resort, String body) {
        return process(resort, body, false);
    }

    static Swipe process(int resort, String body, boolean redelivered) {
        long receivedAt = System.currentTimeMillis();
        Swipe s;
        long publishedAt;
        try {
            JsonObject json = JsonParser.parseString(body).getAsJsonObject();
            String timestamp = field(json, "timestamp");
            publishedAt = Instant.parse(timestamp).toEpochMilli();
            s = new Swipe(field(json, "eventId"),
                    Integer.parseInt(field(json, "skierID")),
                    Integer.parseInt(field(json, "resortID")),
                    Integer.parseInt(field(json, "dayID")),
                    Integer.parseInt(field(json, "liftID")),
                    Integer.parseInt(field(json, "vertical")),
                    timestamp);
        } catch (RuntimeException e) {
            // any parsing problem is a bad message, not something a retry can fix
            throw new IllegalArgumentException("unparseable swipe: " + e.getMessage(), e);
        }
        if (s.resortId != resort) {
            throw new IllegalArgumentException("resortID " + s.resortId + " arrived on queue resort." + resort);
        }
        if (s.vertical <= 0) throw new IllegalArgumentException("vertical must be positive: " + s.vertical);
        // checked here, before counting, so the leaderboard never has a swipe the DB will reject
        // (day_id and lift_id are smallints)
        if (s.dayId < 1 || s.dayId > 366) throw new IllegalArgumentException("dayID must be 1-366: " + s.dayId);
        if (s.liftId < 1 || s.liftId > 32767) throw new IllegalArgumentException("bad liftID: " + s.liftId);

        if (!seen[resort].add(s.eventId) || (redelivered && savedInDb.test(s.eventId))) {
            duplicates.incrementAndGet();
            return s;
        }

        String resortID = String.valueOf(s.resortId);
        String dayID = String.valueOf(s.dayId);
        String skierID = String.valueOf(s.skierId);
        int vertical = s.vertical;
        long total = skierVertical.merge(resortID + ":" + dayID + ":" + skierID, (long) vertical, Long::sum);
        TopN board = resortLeaderboards.computeIfAbsent(resortID + ":" + dayID, k -> new TopN());
        if (board.update(skierID, total)) {
            Board b = new Board(resortID, dayID, board.snapshot());
            latest.put(resort, b);
            pending.put(resort, b);
        }
        lagSamples.add(receivedAt - publishedAt);
        swipesProcessed.incrementAndGet();
        return s;
    }

    /** Startup rebuild: one skier's saved total for a resort/day. Runs before any consumer starts. */
    static void loadTotal(int resort, int day, int skier, long total) {
        String resortID = String.valueOf(resort);
        String dayID = String.valueOf(day);
        String skierID = String.valueOf(skier);
        skierVertical.put(resortID + ":" + dayID + ":" + skierID, total);
        TopN board = resortLeaderboards.computeIfAbsent(resortID + ":" + dayID, k -> new TopN());
        if (board.update(skierID, total)) {
            Board b = new Board(resortID, dayID, board.snapshot());
            latest.put(resort, b);
            pending.put(resort, b);
        }
    }

    /** Mean, p95 and p99 of the lag since the last call, then starts a new window. */
    static String lagSummary() {
        List<Long> lags = new ArrayList<>();
        for (Long v; (v = lagSamples.poll()) != null; ) lags.add(v);
        if (lags.isEmpty()) return "lag=n/a";
        Collections.sort(lags);
        double mean = lags.stream().mapToLong(Long::longValue).average().orElse(0);
        return String.format("lag mean=%.1fms p95=%dms p99=%dms", mean, percentile(lags, 95), percentile(lags, 99));
    }

    /**
     * p50, p95 and p99 of the batch insert times since the last call (successful inserts only),
     * then starts a new window.
     */
    static String writeLatencySummary() {
        List<Long> micros = new ArrayList<>();
        for (Long v; (v = ResortWriter.writeMicros.poll()) != null; ) micros.add(v);
        if (micros.isEmpty()) return "write=n/a";
        Collections.sort(micros);
        return String.format("write p50=%.1fms p95=%.1fms p99=%.1fms (%d inserts)",
                percentile(micros, 50) / 1000.0, percentile(micros, 95) / 1000.0, percentile(micros, 99) / 1000.0,
                micros.size());
    }

    /** Nearest-rank percentile of a sorted list. */
    private static long percentile(List<Long> sorted, int p) {
        int index = (int) Math.ceil(p / 100.0 * sorted.size()) - 1;
        return sorted.get(Math.max(index, 0));
    }

    /**
     * Called by the broadcaster every 200 ms. Returns the JSON to publish: each resort's newest
     * unpublished board, so at most one per resort per tick. On a republish tick, every resort's
     * newest board, so a server that just started or reconnected is filled within 5 s.
     */
    static List<String> snapshotsToPublish(boolean republish) {
        List<String> out = new ArrayList<>();
        for (int r = 1; r <= NUM_RESORTS; r++) {
            Board b = pending.remove(r); // take it, so a board is published once
            if (b == null && republish) b = latest.get(r);
            if (b != null) out.add(b.toJson());
        }
        return out;
    }

    /** One resort's leaderboard at a moment. Immutable, so the broadcaster can read it safely. */
    static final class Board {
        final String resortID;
        final String dayID;
        final List<TopN.Entry> top;

        Board(String resortID, String dayID, List<TopN.Entry> top) {
            this.resortID = resortID;
            this.dayID = dayID;
            this.top = top;
        }

        /** Same shape as the A1 pushes. serverTimestamp is the publish time, for the client's push-latency stats. */
        String toJson() {
            StringBuilder sb = new StringBuilder();
            sb.append("{\"resortID\":\"").append(resortID).append("\",");
            sb.append("\"dayID\":\"").append(dayID).append("\",");
            sb.append("\"serverTimestamp\":\"").append(Instant.now()).append("\",");
            sb.append("\"top\":[");
            for (int i = 0; i < top.size(); i++) {
                if (i > 0) sb.append(",");
                sb.append("{\"rank\":").append(i + 1)
                  .append(",\"skierID\":\"").append(top.get(i).skierID)
                  .append("\",\"vertical\":").append(top.get(i).vertical).append("}");
            }
            sb.append("]}");
            return sb.toString();
        }
    }

    private static String field(JsonObject o, String name) {
        if (!o.has(name) || o.get(name).isJsonNull()) throw new IllegalArgumentException("missing " + name);
        String v = o.get(name).getAsString();
        if (v.isEmpty()) throw new IllegalArgumentException("empty " + name);
        return v;
    }

    /**
     * eventIds seen in the last 5-10 minutes, as two sets that rotate every 5 minutes.
     * Kept short because it is all in memory: at 6000 swipes/s, 1 hour would be 20M+ ids (GBs).
     * Enough for the duplicates it has to catch:
     * - a client retry is published seconds after the first copy, into the same queue, so the
     *   two copies are delivered seconds apart even when the queue is backed up
     * - a redelivery (crash, reconnect) is marked isRedeliver and also checked against the DB
     * Not thread-safe: each resort's thread has its own.
     */
    static class SeenIds {
        private static final long TTL_MS = 300_000;
        private Set<String> current = new HashSet<>();
        private Set<String> previous = new HashSet<>();
        private long rotatedAt = System.currentTimeMillis();

        /** True if new (and records it), false if already seen. */
        boolean add(String eventId) {
            long now = System.currentTimeMillis();
            if (now - rotatedAt > TTL_MS) {
                previous = current;
                current = new HashSet<>();
                rotatedAt = now;
            }
            return !previous.contains(eventId) && current.add(eventId);
        }
    }

    /** Must match the ingest server's declarations exactly, or the broker refuses with PRECONDITION_FAILED. */
    private static void declareQueues(Channel ch) throws IOException {
        ch.exchangeDeclare(EXCHANGE, BuiltinExchangeType.TOPIC, true);
        ch.exchangeDeclare("skitrak.dlx", BuiltinExchangeType.FANOUT, true);
        ch.queueDeclare("skitrak.dlq", true, false, false, null);
        ch.queueBind("skitrak.dlq", "skitrak.dlx", "");

        Map<String, Object> args = Map.of(
                "x-max-length", 100_000,
                "x-overflow", "reject-publish",
                "x-message-ttl", 3_600_000,
                "x-dead-letter-exchange", "skitrak.dlx");
        for (int r = 1; r <= NUM_RESORTS; r++) {
            ch.queueDeclare("resort." + r, true, false, false, args);
            ch.queueBind("resort." + r, EXCHANGE, "resort." + r);
        }
    }

    private static String requiredEnv(String name) {
        String v = System.getenv(name);
        if (v == null || v.isBlank()) throw new IllegalStateException(name + " is not set");
        return v;
    }

    private static int intEnv(String name, int def) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? def : Integer.parseInt(v.trim());
    }
}
