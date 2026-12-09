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

/**
 * Consumer: one channel and one consumer per resort queue. Aggregates each skier's vertical,
 * keeps each resort's top 10, and broadcasts leaderboard snapshots to leaderboard.fanout.
 *
 * The client library runs a channel's callbacks one at a time, in delivery order, so each
 * resort's swipes are handled by one thread at a time. All work and the ack happen inside
 * the callback. CONSUMER_THREADS sizes the callback pool; 10 lets every resort run in parallel.
 *
 * Environment variables: RABBIT_HOST (required), RABBIT_USER, RABBIT_PASS,
 * CONSUMER_THREADS (default 10), PREFETCH (default 50), HEALTH_PORT (default 8081).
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
    /** Waits before retries 1, 2 and 3 of a failed swipe. */
    static final long[] RETRY_BACKOFF_MS = {50, 100, 200};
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
    static final AtomicLong retries = new AtomicLong();
    /** Should stay 0: counts times two threads were inside the same resort's callback at once. */
    static final AtomicLong orderingViolations = new AtomicLong();
    private static final AtomicInteger[] inFlight = new AtomicInteger[NUM_RESORTS + 1];

    public static void main(String[] args) throws Exception {
        int threads = intEnv("CONSUMER_THREADS", 10);
        int prefetch = intEnv("PREFETCH", 50);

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
        for (int r = 1; r <= NUM_RESORTS; r++) {
            Channel ch = conn.createChannel();
            ch.basicQos(prefetch);
            String queue = "resort." + r;
            ch.basicConsume(queue, false, onSwipe(ch, r),
                    tag -> fatalReason = "broker cancelled the consumer on " + queue);
        }
        System.err.println("consuming " + NUM_RESORTS + " resort queues, threads=" + threads + ", prefetch=" + prefetch);

        // Broadcaster: one thread, one channel used only by it. Snapshots are fire-and-forget (no confirms,
        // not persistent): a lost one is replaced by the next publish or the 5 s republish.
        Channel broadcast = conn.createChannel();
        broadcast.exchangeDeclare(FANOUT, BuiltinExchangeType.FANOUT, true); // must match the servers
        ScheduledExecutorService broadcaster = Executors.newSingleThreadScheduledExecutor();
        AtomicLong ticks = new AtomicLong();
        broadcaster.scheduleAtFixedRate(() -> {
            boolean republish = ticks.incrementAndGet() % REPUBLISH_EVERY_TICKS == 0;
            for (String json : snapshotsToPublish(republish)) {
                try {
                    broadcast.basicPublish(FANOUT, "", null, json.getBytes(StandardCharsets.UTF_8));
                } catch (Exception e) {
                    System.err.println("broadcast failed: " + e.getMessage());
                }
            }
        }, BROADCAST_INTERVAL_MS, BROADCAST_INTERVAL_MS, TimeUnit.MILLISECONDS);

        // Graceful shutdown: closing the connection stops deliveries; unacked messages are redelivered later.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            broadcaster.shutdown();
            try {
                conn.close(5000);
            } catch (Exception ignored) {
                // shutting down
            }
            callbackPool.shutdown();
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

        // Main thread: log progress and check health every 10 s. When unhealthy, exit with an
        // error so systemd (Restart=always) starts a fresh process.
        long last = 0;
        long downSince = 0;
        while (true) {
            TimeUnit.SECONDS.sleep(10);
            long now = swipesProcessed.get();
            System.err.printf("processed=%d (%.0f/s) %s duplicates=%d retries=%d failed=%d orderingViolations=%d%n",
                    now, (now - last) / 10.0, lagSummary(), duplicates.get(), retries.get(), failed.get(),
                    orderingViolations.get());
            last = now;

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
                + ",\"retries\":" + retries.get()
                + ",\"failed\":" + failed.get()
                + ",\"orderingViolations\":" + orderingViolations.get() + "}";
    }

    /** Runs on the callback pool, never concurrently for the same channel. Acks only after the work succeeds. */
    private static DeliverCallback onSwipe(Channel ch, int resort) {
        return (consumerTag, delivery) -> {
            long tag = delivery.getEnvelope().getDeliveryTag();
            if (inFlight[resort].incrementAndGet() > 1) orderingViolations.incrementAndGet();
            try {
                String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
                if (processWithRetry(resort, body, ConsumerApp::process)) {
                    ch.basicAck(tag, false);
                } else {
                    failed.incrementAndGet();
                    ch.basicNack(tag, false, false); // not requeued: dead-lettered to skitrak.dlq
                }
            } catch (InterruptedException e) {
                // shutting down mid-retry: no ack, so the broker redelivers it later
                Thread.currentThread().interrupt();
            } finally {
                inFlight[resort].decrementAndGet();
            }
        };
    }

    /**
     * Runs the processing step. A bad message (IllegalArgumentException) fails at once: retrying
     * would fail the same way. Any other exception is retried up to 3 times on this same thread,
     * so the resort's order is kept. Returns true to ack, false to send to the DLQ.
     */
    static boolean processWithRetry(int resort, String body, java.util.function.BiConsumer<Integer, String> step)
            throws InterruptedException {
        for (int attempt = 0; ; attempt++) {
            try {
                step.accept(resort, body);
                return true;
            } catch (IllegalArgumentException e) {
                System.err.println("resort " + resort + ": bad message, to DLQ: " + e.getMessage());
                return false;
            } catch (RuntimeException e) {
                if (attempt == RETRY_BACKOFF_MS.length) {
                    System.err.println("resort " + resort + ": failed after " + attempt + " retries, to DLQ: " + e);
                    return false;
                }
                retries.incrementAndGet();
                Thread.sleep(RETRY_BACKOFF_MS[attempt]);
            }
        }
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
     * 2. seen check: a duplicate is skipped (the caller still acks it)
     * 3. record the id, add the vertical, update the top-N: in-memory only, cannot fail halfway
     * 4. if the top-N changed, hand a copy to the broadcaster (it publishes at most every 200 ms)
     * The caller acks after this returns.
     */
    static void process(int resort, String body) {
        long receivedAt = System.currentTimeMillis();
        String eventId, resortID, dayID, skierID;
        int vertical;
        long publishedAt;
        try {
            JsonObject swipe = JsonParser.parseString(body).getAsJsonObject();
            eventId = field(swipe, "eventId");
            resortID = field(swipe, "resortID");
            dayID = field(swipe, "dayID");
            skierID = field(swipe, "skierID");
            vertical = Integer.parseInt(field(swipe, "vertical"));
            publishedAt = Instant.parse(field(swipe, "timestamp")).toEpochMilli();
        } catch (RuntimeException e) {
            // any parsing problem is a bad message, not something a retry can fix
            throw new IllegalArgumentException("unparseable swipe: " + e.getMessage(), e);
        }
        if (!resortID.equals(String.valueOf(resort))) {
            throw new IllegalArgumentException("resortID " + resortID + " arrived on queue resort." + resort);
        }
        if (vertical <= 0) throw new IllegalArgumentException("vertical must be positive: " + vertical);

        if (!seen[resort].add(eventId)) {
            duplicates.incrementAndGet();
            return;
        }

        long total = skierVertical.merge(resortID + ":" + dayID + ":" + skierID, (long) vertical, Long::sum);
        TopN board = resortLeaderboards.computeIfAbsent(resortID + ":" + dayID, k -> new TopN());
        if (board.update(skierID, total)) {
            Board b = new Board(resortID, dayID, board.snapshot());
            latest.put(resort, b);
            pending.put(resort, b);
        }
        lagSamples.add(receivedAt - publishedAt);
        swipesProcessed.incrementAndGet();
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
     * eventIds seen in the last 1-2 hours, as two sets that rotate every hour.
     * 1 hour is the queue's message TTL, so no copy of a swipe can arrive later than that.
     * Not thread-safe: each resort's thread has its own.
     */
    static class SeenIds {
        private static final long TTL_MS = 3_600_000;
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
