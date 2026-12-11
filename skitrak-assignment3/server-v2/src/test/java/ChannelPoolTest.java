import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/** ChannelPool against the in-memory fake broker. */
class ChannelPoolTest {

    private static final int SIZE = 8;

    private final FakeBroker broker = new FakeBroker();
    private ChannelPool pool;

    private void newPool(long borrowTimeoutMs) throws Exception {
        pool = new ChannelPool(broker.factory(), SIZE, borrowTimeoutMs);
        pool.init();
    }

    @AfterEach
    void tearDown() {
        if (pool != null) pool.close();
    }

    @Test
    void oneConnectionAndChannelsAreReused() throws Exception {
        newPool(100);
        for (int i = 0; i < 1000; i++) pool.returnChannel(pool.borrowChannel());
        assertEquals(1, broker.connections.size());
        assertEquals(SIZE, broker.channelsCreated.get(), "no channel opened per publish");
        assertEquals(SIZE, broker.confirmSelects.get(), "every channel in confirm mode");
    }

    @Test
    void borrowReturnsNullAfterTimeoutWhenAllChannelsAreOut() throws Exception {
        newPool(100);
        for (int i = 0; i < SIZE; i++) assertNotNull(pool.borrowChannel());
        long start = System.nanoTime();
        assertNull(pool.borrowChannel());
        long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(ms >= 90 && ms < 1000, "waited " + ms + " ms");
    }

    @Test
    void deadChannelIsReplacedOnReturn() throws Exception {
        newPool(100);
        Channel ch = pool.borrowChannel();
        broker.killChannel(ch);
        pool.returnChannel(ch);
        for (int i = 0; i < SIZE; i++) assertTrue(pool.borrowChannel().isOpen());
        assertEquals(1, broker.connections.size());
    }

    @Test
    void reconnectsAfterDropAndIgnoresOldChannels() throws Exception {
        newPool(100);
        Channel held = pool.borrowChannel();

        broker.dropConnection(0);
        waitUntil(() -> pool.isConnected() && broker.connections.size() == 2);

        pool.returnChannel(held); // from the old connection: must not re-enter the pool
        for (int i = 0; i < SIZE; i++) {
            assertSame(broker.connections.get(1), pool.borrowChannel().getConnection());
        }
        assertNull(pool.borrowChannel());
    }

    @Test
    void borrowFailsFastWhileDownAndRetriesUntilBrokerIsBack() throws Exception {
        newPool(5000);
        broker.refuseConnections.set(true);
        broker.dropConnection(0);

        long start = System.nanoTime();
        assertNull(pool.borrowChannel());
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 500, "should not wait while down");

        waitUntil(() -> broker.openAttempts.get() >= 3); // first try, then after 1 s
        broker.refuseConnections.set(false);
        waitUntil(pool::isConnected);
        assertNotNull(pool.borrowChannel());
    }

    @Test
    void oneThreadPerChannelUnderContention() throws Exception {
        newPool(2000);
        Map<Channel, Boolean> inUse = new ConcurrentHashMap<>();
        AtomicBoolean problem = new AtomicBoolean(false);
        int threads = 64;
        ExecutorService exec = Executors.newFixedThreadPool(threads);
        CountDownLatch done = new CountDownLatch(threads);
        for (int t = 0; t < threads; t++) {
            exec.submit(() -> {
                try {
                    for (int i = 0; i < 500; i++) {
                        Channel ch = pool.borrowChannel();
                        if (ch == null || inUse.putIfAbsent(ch, true) != null) problem.set(true);
                        inUse.remove(ch);
                        pool.returnChannel(ch);
                    }
                } catch (Exception e) {
                    problem.set(true);
                } finally {
                    done.countDown();
                }
            });
        }
        assertTrue(done.await(30, TimeUnit.SECONDS));
        exec.shutdown();
        assertFalse(problem.get(), "a channel was shared, or a borrow failed");
        assertEquals(SIZE, broker.channelsCreated.get());
    }

    private static void waitUntil(java.util.function.BooleanSupplier cond) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!cond.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) fail("condition not reached in 10 s");
            Thread.sleep(10);
        }
    }
}
