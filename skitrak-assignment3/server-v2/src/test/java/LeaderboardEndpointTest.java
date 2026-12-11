import org.junit.jupiter.api.Test;

import javax.websocket.RemoteEndpoint;
import javax.websocket.Session;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

/** Snapshots from the backplane reach only this server's subscribers of that resort. */
class LeaderboardEndpointTest {

    @Test
    void snapshotGoesToSubscribersOfThatResortOnly() {
        List<String> a = new CopyOnWriteArrayList<>();
        List<String> b = new CopyOnWriteArrayList<>();
        new LeaderboardEndpoint().onOpen(session(a), "7");
        new LeaderboardEndpoint().onOpen(session(b), "8");

        String snap = "{\"resortID\":\"7\",\"top\":[]}";
        LeaderboardEndpoint.onSnapshot(snap);

        assertEquals(List.of(snap), a);
        assertTrue(b.isEmpty());
    }

    @Test
    void newSubscriberGetsLatestSnapshotRightAway() {
        LeaderboardEndpoint.onSnapshot("{\"resortID\":\"9\",\"v\":1}");
        LeaderboardEndpoint.onSnapshot("{\"resortID\":\"9\",\"v\":2}");

        List<String> received = new CopyOnWriteArrayList<>();
        new LeaderboardEndpoint().onOpen(session(received), "9");
        assertEquals(List.of("{\"resortID\":\"9\",\"v\":2}"), received);
    }

    @Test
    void badMessageIsIgnored() {
        assertDoesNotThrow(() -> LeaderboardEndpoint.onSnapshot("not json"));
        assertDoesNotThrow(() -> LeaderboardEndpoint.onSnapshot("{\"top\":[]}"));
    }

    @Test
    void pingReachesEveryOpenSession() {
        List<String> a = new CopyOnWriteArrayList<>();
        List<String> b = new CopyOnWriteArrayList<>();
        new LeaderboardEndpoint().onOpen(session(a), "5");
        new LeaderboardEndpoint().onOpen(session(b), "6");
        LeaderboardEndpoint.pingAll();
        assertTrue(a.contains("PING"));
        assertTrue(b.contains("PING"));
    }

    private Session session(List<String> received) {
        RemoteEndpoint.Async remote = (RemoteEndpoint.Async) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[]{RemoteEndpoint.Async.class},
                (proxy, m, args) -> {
                    if (m.getName().equals("sendText") && args.length == 1) received.add((String) args[0]);
                    if (m.getName().equals("sendPing")) received.add("PING");
                    return null;
                });
        return (Session) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[]{Session.class},
                (proxy, m, args) -> {
                    switch (m.getName()) {
                        case "isOpen": return true;
                        case "getAsyncRemote": return remote;
                        case "hashCode": return System.identityHashCode(proxy);
                        case "equals": return proxy == args[0];
                        default: return null;
                    }
                });
    }
}
