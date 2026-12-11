import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class ProcessTest {

    @BeforeEach
    void reset() {
        ConsumerApp.skierVertical.clear();
        ConsumerApp.initState();
        ConsumerApp.savedInDb = eventId -> false;
    }

    @Test
    void rebuildLoadsTotalsAndNewSwipesAddToThem() {
        ConsumerApp.loadTotal(3, 1, 42, 5_000);
        ConsumerApp.loadTotal(3, 1, 43, 7_000);
        assertEquals(5_000L, ConsumerApp.skierVertical.get("3:1:42"));

        ConsumerApp.process(3, swipe(id(), 3, 1, 42, 3_000)); // 42 now has 8000, passes 43
        assertEquals(8_000L, ConsumerApp.skierVertical.get("3:1:42"));
        List<TopN.Entry> top = ConsumerApp.resortLeaderboards.get("3:1").snapshot();
        assertEquals("42", top.get(0).skierID);
        assertEquals("43", top.get(1).skierID);
    }

    @Test
    void redeliveredSwipeAlreadyInDbIsNotCountedAgain() {
        String eventId = id();
        ConsumerApp.loadTotal(3, 1, 42, 200); // saved before the crash, so the rebuild counted it
        ConsumerApp.savedInDb = id -> id.equals(eventId);

        ConsumerApp.process(3, swipe(eventId, 3, 1, 42, 200), true);
        assertEquals(200L, ConsumerApp.skierVertical.get("3:1:42"));
    }

    @Test
    void redeliveredSwipeNotInDbIsCounted() {
        ConsumerApp.process(3, swipe(id(), 3, 1, 42, 200), true); // was never saved before the crash
        assertEquals(200L, ConsumerApp.skierVertical.get("3:1:42"));
    }

    @Test
    void firstDeliveryDoesNotAskTheDb() {
        ConsumerApp.savedInDb = id -> { throw new AssertionError("only redeliveries are checked"); };
        ConsumerApp.process(3, swipe(id(), 3, 1, 42, 200), false);
        assertEquals(200L, ConsumerApp.skierVertical.get("3:1:42"));
    }

    private static String swipe(String eventId, int resort, int day, int skier, int vertical) {
        return "{\"eventId\":\"" + eventId + "\",\"resortID\":\"" + resort + "\",\"dayID\":\"" + day
                + "\",\"skierID\":\"" + skier + "\",\"liftID\":\"5\",\"vertical\":" + vertical
                + ",\"time\":217,\"timestamp\":\"2026-12-06T10:00:00Z\",\"serverId\":\"i-1\"}";
    }

    private static String id() {
        return UUID.randomUUID().toString();
    }

    @Test
    void addsVerticalToSkierTotal() {
        ConsumerApp.process(3, swipe(id(), 3, 1, 42, 200));
        ConsumerApp.process(3, swipe(id(), 3, 1, 42, 150));
        assertEquals(350L, ConsumerApp.skierVertical.get("3:1:42"));
    }

    @Test
    void duplicateEventIdIsCountedOnce() {
        String eventId = id();
        long dupsBefore = ConsumerApp.duplicates.get();
        ConsumerApp.process(3, swipe(eventId, 3, 1, 42, 200));
        ConsumerApp.process(3, swipe(eventId, 3, 1, 42, 200)); // redelivery
        assertEquals(200L, ConsumerApp.skierVertical.get("3:1:42"));
        assertEquals(dupsBefore + 1, ConsumerApp.duplicates.get());
    }

    @Test
    void daysAndResortsAreSeparateTotals() {
        ConsumerApp.process(3, swipe(id(), 3, 1, 42, 200));
        ConsumerApp.process(3, swipe(id(), 3, 2, 42, 100));
        ConsumerApp.process(4, swipe(id(), 4, 1, 42, 60));
        assertEquals(200L, ConsumerApp.skierVertical.get("3:1:42"));
        assertEquals(100L, ConsumerApp.skierVertical.get("3:2:42"));
        assertEquals(60L, ConsumerApp.skierVertical.get("4:1:42"));
    }

    @Test
    void changedBoardIsPublishedOncePerTickAndRepublishedLater() {
        ConsumerApp.process(3, swipe(id(), 3, 1, 42, 200));
        ConsumerApp.process(3, swipe(id(), 3, 1, 43, 300)); // two changes before the tick

        List<String> tick1 = ConsumerApp.snapshotsToPublish(false);
        assertEquals(1, tick1.size(), "only the newest board for the resort");
        JsonObject board = JsonParser.parseString(tick1.get(0)).getAsJsonObject();
        assertEquals("3", board.get("resortID").getAsString());
        JsonArray top = board.getAsJsonArray("top");
        assertEquals("43", top.get(0).getAsJsonObject().get("skierID").getAsString());
        assertEquals(300, top.get(0).getAsJsonObject().get("vertical").getAsLong());
        assertEquals(2, top.get(1).getAsJsonObject().get("rank").getAsInt());

        assertTrue(ConsumerApp.snapshotsToPublish(false).isEmpty(), "nothing changed since");
        assertEquals(1, ConsumerApp.snapshotsToPublish(true).size(), "5 s republish sends the latest again");
    }

    @Test
    void healthJsonShowsStateAndCounters() {
        JsonObject up = JsonParser.parseString(ConsumerApp.healthJson(true)).getAsJsonObject();
        assertEquals("UP", up.get("status").getAsString());
        assertTrue(up.has("processed") && up.has("orderingViolations"));
        assertEquals("DOWN", JsonParser.parseString(ConsumerApp.healthJson(false)).getAsJsonObject()
                .get("status").getAsString());
    }

    @Test
    void duplicateDoesNotTriggerBroadcast() {
        String eventId = id();
        ConsumerApp.process(3, swipe(eventId, 3, 1, 42, 200));
        ConsumerApp.snapshotsToPublish(false);
        ConsumerApp.process(3, swipe(eventId, 3, 1, 42, 200));
        assertTrue(ConsumerApp.snapshotsToPublish(false).isEmpty());
    }

    @Test
    void invalidMessageThrowsAndChangesNothing() {
        String eventId = id();
        assertThrows(RuntimeException.class, () -> ConsumerApp.process(3, "not json"));
        assertThrows(RuntimeException.class, () -> ConsumerApp.process(3, "{\"eventId\":\"" + eventId + "\"}"));
        assertThrows(RuntimeException.class, () -> ConsumerApp.process(3, swipe(eventId, 4, 1, 42, 200))); // wrong queue
        assertThrows(RuntimeException.class, () -> ConsumerApp.process(3, swipe(eventId, 3, 1, 42, 0)));
        assertThrows(RuntimeException.class, () -> ConsumerApp.process(3, swipe(eventId, 3, 367, 42, 200))); // day too big for the DB
        assertTrue(ConsumerApp.skierVertical.isEmpty());

        // the id was not recorded, so a valid copy still counts
        ConsumerApp.process(3, swipe(eventId, 3, 1, 42, 200));
        assertEquals(200L, ConsumerApp.skierVertical.get("3:1:42"));
    }
}
