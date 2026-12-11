import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;

/**
 * Writes batches to the swipes table.
 *
 * One statement per batch: the columns go in as arrays and unnest() turns them back into rows,
 * so the same prepared statement works for any batch size. Autocommit is on, so the statement
 * is its own transaction: when executeUpdate returns, the batch has committed.
 *
 * ON CONFLICT (event_id) DO NOTHING makes it idempotent: a redelivered swipe, or the same
 * eventId twice in one batch, is skipped.
 */
final class PgSwipeStore implements SwipeStore, AutoCloseable {

    private static final String INSERT =
            "INSERT INTO swipes (event_id, skier_id, resort_id, day_id, lift_id, vertical, ts) "
            + "SELECT e::uuid, s, r, d, l, v, t::timestamptz "
            + "FROM unnest(?::text[], ?::int[], ?::int[], ?::int[], ?::int[], ?::int[], ?::text[]) "
            + "AS u(e, s, r, d, l, v, t) "
            + "ON CONFLICT (event_id) DO NOTHING";

    private static final String TOTALS =
            "SELECT resort_id, day_id, skier_id, sum(vertical) FROM swipes GROUP BY resort_id, day_id, skier_id";

    private static final String EXISTS = "SELECT 1 FROM swipes WHERE event_id = ?::uuid";

    /** Receives one row of the startup rebuild. */
    interface TotalsSink {
        void accept(int resort, int day, int skier, long total);
    }

    private final HikariDataSource pool;

    /** poolSize: one connection per resort writer, plus a few for redelivery checks. */
    PgSwipeStore(String url, String user, String password, int poolSize) {
        HikariConfig c = new HikariConfig();
        c.setJdbcUrl(url);
        c.setUsername(user);
        c.setPassword(password);
        c.setPoolName("skitrak-db");
        c.setMaximumPoolSize(poolSize);
        c.setMinimumIdle(poolSize);
        c.setConnectionTimeout(5_000);
        c.setAutoCommit(true);
        pool = new HikariDataSource(c);
    }

    @Override
    public void insert(List<Swipe> batch) throws Exception {
        int n = batch.size();
        String[] eventIds = new String[n];
        Integer[] skiers = new Integer[n];
        Integer[] resorts = new Integer[n];
        Integer[] days = new Integer[n];
        Integer[] lifts = new Integer[n];
        Integer[] verticals = new Integer[n];
        String[] timestamps = new String[n];
        for (int i = 0; i < n; i++) {
            Swipe s = batch.get(i);
            eventIds[i] = s.eventId;
            skiers[i] = s.skierId;
            resorts[i] = s.resortId;
            days[i] = s.dayId;
            lifts[i] = s.liftId;
            verticals[i] = s.vertical;
            timestamps[i] = s.timestamp;
        }
        try (Connection conn = pool.getConnection();
             PreparedStatement ps = conn.prepareStatement(INSERT)) {
            ps.setArray(1, conn.createArrayOf("text", eventIds));
            ps.setArray(2, conn.createArrayOf("int4", skiers));
            ps.setArray(3, conn.createArrayOf("int4", resorts));
            ps.setArray(4, conn.createArrayOf("int4", days));
            ps.setArray(5, conn.createArrayOf("int4", lifts));
            ps.setArray(6, conn.createArrayOf("int4", verticals));
            ps.setArray(7, conn.createArrayOf("text", timestamps));
            ps.executeUpdate();
        }
    }

    /**
     * Startup: every skier's total per resort/day, streamed to the sink. Returns the number of rows.
     * Autocommit is off only so the driver streams the rows instead of loading them all at once.
     */
    long loadTotals(TotalsSink sink) throws SQLException {
        long rows = 0;
        try (Connection conn = pool.getConnection()) {
            conn.setAutoCommit(false);
            try (PreparedStatement ps = conn.prepareStatement(TOTALS)) {
                ps.setFetchSize(10_000);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        sink.accept(rs.getInt(1), rs.getInt(2), rs.getInt(3), rs.getLong(4));
                        rows++;
                    }
                }
            } finally {
                conn.rollback(); // read-only: nothing to commit
                conn.setAutoCommit(true);
            }
        }
        return rows;
    }

    /** True if this swipe is already in the table. Uses the primary key. */
    boolean exists(String eventId) throws SQLException {
        try (Connection conn = pool.getConnection();
             PreparedStatement ps = conn.prepareStatement(EXISTS)) {
            ps.setString(1, eventId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    /**
     * Connection pool right now, for the 10 s log line. waiting > 0 means threads are queued for a
     * connection: the pool is too small for the writers.
     */
    String poolStats() {
        var p = pool.getHikariPoolMXBean();
        if (p == null) return "dbPool=n/a";
        return String.format("dbPool active=%d idle=%d waiting=%d total=%d",
                p.getActiveConnections(), p.getIdleConnections(), p.getThreadsAwaitingConnection(),
                p.getTotalConnections());
    }

    @Override
    public void close() {
        pool.close();
    }
}
