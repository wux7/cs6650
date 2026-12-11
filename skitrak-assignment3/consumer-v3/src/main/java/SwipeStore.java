import java.util.List;

/** Where batches are persisted. An interface so tests can use a fake instead of Postgres. */
interface SwipeStore {
    /**
     * Writes the batch in one transaction. Returns only after it has committed.
     * Must be idempotent: rows whose eventId is already stored are skipped.
     */
    void insert(List<Swipe> batch) throws Exception;
}
