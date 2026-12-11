import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;

import javax.servlet.ServletContextEvent;
import javax.servlet.ServletContextListener;
import javax.servlet.annotation.WebListener;
import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

/**
 * Startup: reads the server id, opens the channel pool, declares the queues, starts the backplane.
 * Fails deployment if RabbitMQ is unreachable at startup; after that, drops are handled by reconnecting.
 *
 * Environment variables: RABBIT_HOST (required), RABBIT_USER, RABBIT_PASS, POOL_SIZE (default 40),
 * DB_URL (required, e.g. jdbc:postgresql://host:5432/skitrak), DB_USER, DB_PASS, DB_POOL_SIZE (default 5).
 * The database may be down at startup: only the stats API needs it, and it returns 503 meanwhile.
 * RATE_LIMIT_PER_SERVER: swipe POSTs per second this server accepts (default 0 = no limit).
 */
@WebListener
public class AppContextListener implements ServletContextListener {

    public static final String POOL = "skitrak.pool";
    public static final String SERVER_ID = "skitrak.serverId";
    public static final String STATS = "skitrak.stats";
    public static final String DB = "skitrak.db";
    public static final String LIMITER = "skitrak.limiter";

    public static final String EXCHANGE = "skitrak.exchange";
    public static final int NUM_RESORTS = 10;
    private static final long BORROW_TIMEOUT_MS = 200;

    private ChannelPool pool;
    private PgStatsSource stats;

    @Override
    public void contextInitialized(ServletContextEvent event) {
        try {
            String serverId = readServerId();
            System.err.println("serverId = " + serverId);

            String poolSize = System.getenv("POOL_SIZE");
            pool = new ChannelPool(newFactory(), poolSize == null ? 40 : Integer.parseInt(poolSize), BORROW_TIMEOUT_MS);
            pool.init();
            declareQueues();
            LeaderboardEndpoint.startBackplane(newFactory());

            String dbUrl = System.getenv("DB_URL");
            if (dbUrl == null) throw new IllegalStateException("DB_URL is not set");
            String dbPoolSize = System.getenv("DB_POOL_SIZE");
            stats = new PgStatsSource(dbUrl,
                    System.getenv().getOrDefault("DB_USER", "skitrak"),
                    System.getenv().getOrDefault("DB_PASS", ""),
                    dbPoolSize == null ? 5 : Integer.parseInt(dbPoolSize));

            String rateLimit = System.getenv("RATE_LIMIT_PER_SERVER");
            int limit = rateLimit == null || rateLimit.isBlank() ? 0 : Integer.parseInt(rateLimit.trim());
            System.err.println("rate limit = " + (limit > 0 ? limit + " swipes/s" : "none"));
            if (limit > 0) event.getServletContext().setAttribute(LIMITER, new TokenBucket(limit));

            event.getServletContext().setAttribute(STATS, stats);
            event.getServletContext().setAttribute(DB, stats.dataSource());
            event.getServletContext().setAttribute(POOL, pool);
            event.getServletContext().setAttribute(SERVER_ID, serverId);
        } catch (Exception e) {
            throw new IllegalStateException("startup failed: " + e.getMessage(), e);
        }
    }

    @Override
    public void contextDestroyed(ServletContextEvent event) {
        LeaderboardEndpoint.stopBackplane();
        if (stats != null) stats.close();
        if (pool != null) pool.close();
    }

    private static ConnectionFactory newFactory() {
        String host = System.getenv("RABBIT_HOST");
        if (host == null) throw new IllegalStateException("RABBIT_HOST is not set");
        ConnectionFactory f = new ConnectionFactory();
        f.setHost(host);
        f.setUsername(System.getenv().getOrDefault("RABBIT_USER", "guest"));
        f.setPassword(System.getenv().getOrDefault("RABBIT_PASS", "guest"));
        f.setRequestedHeartbeat(15); // notice a dead TCP connection within ~30 s
        return f;
    }

    /**
     * Topic exchange and one durable queue per resort. A full queue rejects new publishes
     * (the publisher gets a nack, the client a 503); expired messages go to the DLQ.
     * Durable, so they survive broker restarts and don't need re-declaring after a reconnect.
     */
    private void declareQueues() throws IOException, InterruptedException {
        Channel ch = pool.borrowChannel();
        if (ch == null) throw new IOException("no channel available to declare queues");
        try {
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
        } finally {
            pool.returnChannel(ch);
        }
    }

    /** EC2 instance id from the metadata service (IMDSv2), or the hostname when not on EC2. */
    private static String readServerId() throws IOException {
        try {
            HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
            String token = http.send(HttpRequest.newBuilder(URI.create("http://169.254.169.254/latest/api/token"))
                            .header("X-aws-ec2-metadata-token-ttl-seconds", "60")
                            .PUT(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString()).body();
            return http.send(HttpRequest.newBuilder(URI.create("http://169.254.169.254/latest/meta-data/instance-id"))
                            .header("X-aws-ec2-metadata-token", token).build(),
                    HttpResponse.BodyHandlers.ofString()).body().trim();
        } catch (Exception e) {
            return InetAddress.getLocalHost().getHostName();
        }
    }
}
