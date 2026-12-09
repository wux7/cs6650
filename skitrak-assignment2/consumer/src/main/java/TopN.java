import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Top skiers by total vertical for one resort and day. Not thread-safe: only that resort's thread updates it.
 *
 * Totals only go up, so a skier outside the list can enter only by beating the current last place,
 * and a skier in the list can leave only by being pushed out. That keeps each update to a scan of N entries.
 */
public class TopN {

    public static final int N = 10;

    /** One row. Immutable, so a copied list can be read safely by another thread. */
    public static final class Entry {
        public final String skierID;
        public final long vertical;

        Entry(String skierID, long vertical) {
            this.skierID = skierID;
            this.vertical = vertical;
        }
    }

    // highest vertical first; ties by skierID so the order is stable
    private static final Comparator<Entry> ORDER =
            Comparator.comparingLong((Entry e) -> -e.vertical).thenComparing(e -> e.skierID);

    private final List<Entry> entries = new ArrayList<>(N + 1);

    /** Records the skier's new total. Returns true if the top-N changed (who is in it, order, or a shown total). */
    public boolean update(String skierID, long total) {
        for (int i = 0; i < entries.size(); i++) {
            if (entries.get(i).skierID.equals(skierID)) {
                entries.set(i, new Entry(skierID, total));
                entries.sort(ORDER);
                return true;
            }
        }
        if (entries.size() == N && total <= entries.get(N - 1).vertical) {
            return false; // not enough to get in; on a tie the skier already listed keeps the place
        }
        entries.add(new Entry(skierID, total));
        entries.sort(ORDER);
        if (entries.size() > N) entries.remove(N);
        return true;
    }

    /** An immutable copy, safe to hand to the broadcaster thread. */
    public List<Entry> snapshot() {
        return List.copyOf(entries);
    }
}
