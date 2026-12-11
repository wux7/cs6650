import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class TopNTest {

    private static List<String> ids(TopN t) {
        return t.snapshot().stream().map(e -> e.skierID).collect(Collectors.toList());
    }

    @Test
    void keepsTenHighestInOrder() {
        TopN t = new TopN();
        for (int s = 1; s <= 15; s++) t.update("s" + s, s * 100);
        assertEquals(List.of("s15", "s14", "s13", "s12", "s11", "s10", "s9", "s8", "s7", "s6"), ids(t));
        assertEquals(1500, t.snapshot().get(0).vertical);
    }

    @Test
    void reportsOnlyRealChanges() {
        TopN t = new TopN();
        for (int s = 1; s <= 10; s++) assertTrue(t.update("s" + s, s * 100));

        assertFalse(t.update("outsider", 50), "below last place");
        assertFalse(t.update("outsider", 100), "tie with last place: listed skier keeps it");
        assertTrue(t.update("outsider", 150), "beats last place");
        assertFalse(ids(t).contains("s1"));

        assertTrue(t.update("s5", 600), "a listed skier's total changed");
    }

    @Test
    void listedSkierMovesUp() {
        TopN t = new TopN();
        for (int s = 1; s <= 10; s++) t.update("s" + s, s * 100);
        t.update("s1", 2000);
        assertEquals("s1", ids(t).get(0));
        assertEquals(10, t.snapshot().size());
    }

    @Test
    void snapshotIsACopy() {
        TopN t = new TopN();
        t.update("a", 100);
        List<TopN.Entry> snap = t.snapshot();
        t.update("b", 200);
        assertEquals(1, snap.size());
        assertThrows(UnsupportedOperationException.class, () -> snap.add(null));
    }
}
