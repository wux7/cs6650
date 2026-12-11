/** One validated swipe: one row of the swipes table (database/schema.sql). Immutable. */
final class Swipe {
    final String eventId;
    final int skierId;
    final int resortId;
    final int dayId;
    final int liftId;
    final int vertical;
    /** The ingest server's ISO-8601 timestamp; Postgres casts it to timestamptz. */
    final String timestamp;

    Swipe(String eventId, int skierId, int resortId, int dayId, int liftId, int vertical, String timestamp) {
        this.eventId = eventId;
        this.skierId = skierId;
        this.resortId = resortId;
        this.dayId = dayId;
        this.liftId = liftId;
        this.vertical = vertical;
        this.timestamp = timestamp;
    }
}
