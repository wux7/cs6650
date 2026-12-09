import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** In-memory stand-in for RabbitMQ, built from dynamic proxies. Only what the tests use. */
class FakeBroker {

    enum ConfirmMode { ACK, NACK, TIMEOUT }

    static class Published {
        final String exchange;
        final String routingKey;
        final String body;

        Published(String exchange, String routingKey, String body) {
            this.exchange = exchange;
            this.routingKey = routingKey;
            this.body = body;
        }
    }

    final List<Connection> connections = new CopyOnWriteArrayList<>();
    final AtomicInteger channelsCreated = new AtomicInteger();
    final AtomicInteger confirmSelects = new AtomicInteger();
    final AtomicInteger openAttempts = new AtomicInteger();
    final AtomicBoolean refuseConnections = new AtomicBoolean(false);
    final AtomicReference<ConfirmMode> confirmMode = new AtomicReference<>(ConfirmMode.ACK);
    final List<Published> published = new CopyOnWriteArrayList<>();

    private final Map<Connection, FakeConn> state = new ConcurrentHashMap<>();
    private final Set<Channel> deadChannels = ConcurrentHashMap.newKeySet();

    /** A ConnectionFactory whose connections are fakes from this broker. */
    ConnectionFactory factory() {
        return new ConnectionFactory() {
            @Override
            public Connection newConnection() throws IOException {
                return open();
            }
        };
    }

    Connection open() throws IOException {
        openAttempts.incrementAndGet();
        if (refuseConnections.get()) throw new IOException("connection refused");
        FakeConn fc = new FakeConn();
        Connection conn = (Connection) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, m, args) -> {
                    switch (m.getName()) {
                        case "createChannel":
                            if (!fc.open.get()) throw new IOException("connection closed");
                            return newChannel((Connection) proxy);
                        case "isOpen":
                            return fc.open.get();
                        case "addShutdownListener":
                            fc.listeners.add((ShutdownListener) args[0]);
                            return null;
                        case "close":
                        case "abort":
                            fc.open.set(false);
                            return null;
                        case "hashCode":
                            return System.identityHashCode(proxy);
                        case "equals":
                            return proxy == args[0];
                        case "toString":
                            return "FakeConnection";
                        default:
                            return null;
                    }
                });
        state.put(conn, fc);
        connections.add(conn);
        return conn;
    }

    private Channel newChannel(Connection conn) {
        channelsCreated.incrementAndGet();
        return (Channel) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[]{Channel.class},
                (proxy, m, args) -> {
                    Channel self = (Channel) proxy;
                    switch (m.getName()) {
                        case "confirmSelect":
                            confirmSelects.incrementAndGet();
                            return null;
                        case "getConnection":
                            return conn;
                        case "isOpen":
                            return state.get(conn).open.get() && !deadChannels.contains(self);
                        case "close":
                            deadChannels.add(self);
                            return null;
                        case "basicPublish":
                            published.add(new Published((String) args[0], (String) args[1],
                                    new String((byte[]) args[args.length - 1], StandardCharsets.UTF_8)));
                            return null;
                        case "waitForConfirmsOrDie":
                            switch (confirmMode.get()) {
                                case NACK:
                                    deadChannels.add(self); // the real client closes the channel
                                    throw new IOException("nacks received");
                                case TIMEOUT:
                                    deadChannels.add(self);
                                    throw new TimeoutException("timed out waiting for acks");
                                default:
                                    return null;
                            }
                        case "hashCode":
                            return System.identityHashCode(proxy);
                        case "equals":
                            return proxy == args[0];
                        case "toString":
                            return "FakeChannel";
                        default:
                            return null;
                    }
                });
    }

    void killChannel(Channel ch) {
        deadChannels.add(ch);
    }

    /** Simulates the broker dropping the connection (not initiated by the app). */
    void dropConnection(int index) {
        Connection conn = connections.get(index);
        FakeConn fc = state.get(conn);
        fc.open.set(false);
        ShutdownSignalException cause = new ShutdownSignalException(true, false, null, conn);
        for (ShutdownListener l : fc.listeners) l.shutdownCompleted(cause);
    }

    static class FakeConn {
        final AtomicBoolean open = new AtomicBoolean(true);
        final List<ShutdownListener> listeners = new CopyOnWriteArrayList<>();
    }
}
