import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads skier stats from the swipes table (database/schema.sql) with a small connection pool.
 * Read-only, so any server can answer: the servers stay stateless.
 *
 * The data is written behind RabbitMQ by the consumer, so a run the skier just finished can be
 * missing for about a second (queue lag + the consumer's flush interval).
 */
final class PgStatsSource implements StatsSource, AutoCloseable {

    /** Q1 from database/queries.sql. Uses the swipes_skier index. */
    private static final String QUERY =
            "SELECT resort_id, day_id, count(*), sum(vertical), mode() WITHIN GROUP (ORDER BY lift_id) "
            + "FROM swipes WHERE skier_id = ? GROUP BY resort_id, day_id ORDER BY resort_id, day_id";

    private static final int QUERY_TIMEOUT_S = 2;

    private final HikariDataSource pool;

    PgStatsSource(String url, String user, String password, int poolSize) {
        HikariConfig c = new HikariConfig();
        c.setJdbcUrl(url);
        c.setUsername(user);
        c.setPassword(password);
        // The driver sits in the WAR, where DriverManager can't find it by URL; name it directly.
        c.setDriverClassName("org.postgresql.Driver");
        c.setPoolName("skitrak-stats");
        c.setMaximumPoolSize(poolSize);
        c.setMinimumIdle(1);
        c.setConnectionTimeout(2_000);      // database down: fail in 2 s, the servlet returns 503
        c.setInitializationFailTimeout(-1); // start even if the database is down; ingest doesn't need it
        c.setReadOnly(true);
        pool = new HikariDataSource(c);
    }

    @Override
    public List<DayStats> forSkier(int skierID) throws SQLException {
        try (Connection conn = pool.getConnection();
             PreparedStatement ps = conn.prepareStatement(QUERY)) {
            ps.setQueryTimeout(QUERY_TIMEOUT_S);
            ps.setInt(1, skierID);
            List<DayStats> days = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    days.add(new DayStats(rs.getInt(1), rs.getInt(2), rs.getLong(3), rs.getLong(4), rs.getInt(5)));
                }
            }
            return days;
        }
    }

    /** The same small pool, for the metrics API. */
    javax.sql.DataSource dataSource() {
        return pool;
    }

    @Override
    public void close() {
        pool.close();
    }
}
