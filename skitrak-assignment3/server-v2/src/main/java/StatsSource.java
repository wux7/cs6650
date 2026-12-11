import java.sql.SQLException;
import java.util.List;

/** Where skier stats come from. An interface so tests can use a fake instead of Postgres. */
interface StatsSource {

    /** One resort/day of a skier's stats. */
    final class DayStats {
        final int resortID;
        final int dayID;
        final long runs;
        final long vertical;
        final int favoriteLift;

        DayStats(int resortID, int dayID, long runs, long vertical, int favoriteLift) {
            this.resortID = resortID;
            this.dayID = dayID;
            this.runs = runs;
            this.vertical = vertical;
            this.favoriteLift = favoriteLift;
        }
    }

    /** The skier's stats per resort/day; empty if the skier has no swipes. Throws if the database is down. */
    List<DayStats> forSkier(int skierID) throws SQLException;
}
