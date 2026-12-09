import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import java.io.IOException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * One AMQP connection and a fixed number of channels in confirm mode.
 * A thread borrows a channel, publishes, and returns it, so one channel is used by one thread at a time.
 *
 * Reconnection: the client library's automatic recovery is off. When the connection drops,
 * a background thread reconnects with backoff (1 s doubling, at most 5 s) and refills the pool.
 * Until then borrowChannel returns null right away, so request threads don't wait.
 */
public class ChannelPool {

    private final ConnectionFactory factory;
    private final int size;
    private final long borrowTimeoutMs;
    private final BlockingQueue<Channel> pool;

    private volatile Connection connection; // null while disconnected
    private volatile boolean closed = false;

    public ChannelPool(ConnectionFactory factory, int size, long borrowTimeoutMs) {
        this.factory = factory;
        this.size = size;
        this.borrowTimeoutMs = borrowTimeoutMs;
        this.pool = new ArrayBlockingQueue<>(size);
        factory.setAutomaticRecoveryEnabled(false); // we reconnect ourselves
    }

    /** Creates the connection and all channels. Throws if the broker is unreachable. */
    public synchronized void init() throws IOException, TimeoutException {
        if (closed) throw new IOException("pool is closed");
        Connection conn = factory.newConnection();
        try {
            pool.clear();
            for (int i = 0; i < size; i++) pool.offer(newChannel(conn));
        } catch (IOException e) {
            conn.abort();
            throw e;
        }
        connection = conn;
        conn.addShutdownListener(cause -> {
            if (!cause.isInitiatedByApplication()) onConnectionLost(conn);
        });
    }

    /**
     * Returns a channel, or null if none is free within the timeout or the broker is down (caller sends 503).
     * A channel that died while borrowed (a nack or confirm timeout closes it) is replaced here.
     */
    public Channel borrowChannel() throws InterruptedException {
        Connection conn = connection;
        if (conn == null) return null;
        Channel ch = pool.poll(borrowTimeoutMs, TimeUnit.MILLISECONDS);
        if (ch == null || ch.isOpen()) return ch;
        try {
            return newChannel(conn);
        } catch (IOException e) {
            pool.offer(ch); // keep the slot; it will be replaced next time
            return null;
        }
    }

    /** Always call this in a finally block, even if the publish failed. Dead channels go back too. */
    public void returnChannel(Channel ch) {
        Connection conn = connection;
        if (conn != null && ch.getConnection() == conn) pool.offer(ch); // else old connection: pool was refilled
    }

    public boolean isConnected() {
        return connection != null;
    }

    public synchronized void close() {
        closed = true;
        Connection conn = connection;
        connection = null;
        pool.clear();
        if (conn != null) {
            try {
                conn.close();
            } catch (Exception ignored) {
                // shutting down
            }
        }
    }

    private Channel newChannel(Connection conn) throws IOException {
        Channel ch = conn.createChannel();
        ch.confirmSelect();
        return ch;
    }

    private synchronized void onConnectionLost(Connection conn) {
        if (conn != connection) return; // already replaced
        System.err.println("RabbitMQ connection lost, reconnecting");
        connection = null;
        pool.clear();
        Thread t = new Thread(this::reconnect, "rabbitmq-reconnect");
        t.setDaemon(true);
        t.start();
    }

    private void reconnect() {
        long delayMs = 1000;
        while (!closed) {
            try {
                init();
                System.err.println("RabbitMQ reconnected");
                return;
            } catch (Exception e) {
                System.err.println("reconnect failed: " + e.getMessage() + ", retry in " + delayMs + " ms");
            }
            try {
                Thread.sleep(delayMs);
            } catch (InterruptedException e) {
                return;
            }
            delayMs = Math.min(delayMs * 2, 5_000); // short cap: reconnect soon after the broker is back
        }
    }
}
