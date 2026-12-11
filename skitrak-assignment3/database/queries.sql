-- SkiTrak A3 queries. $1, $2 are prepared-statement parameters.

-- ---------------------------------------------------------------------------
-- Write (consumer, one statement per batch)
-- ---------------------------------------------------------------------------

-- INSERT INTO swipes (event_id, skier_id, resort_id, day_id, lift_id, vertical, ts)
-- VALUES ($1, $2, $3, $4, $5, $6, $7), (...), ...
-- ON CONFLICT (event_id) DO NOTHING;

-- ---------------------------------------------------------------------------
-- Core queries
-- ---------------------------------------------------------------------------

-- Q1: skier's stats per resort/day. Target < 200 ms.
SELECT resort_id, day_id,
       count(*)                               AS runs,
       sum(vertical)                          AS vertical,
       mode() WITHIN GROUP (ORDER BY lift_id) AS favorite_lift
FROM swipes
WHERE skier_id = $1
GROUP BY resort_id, day_id;

-- Q2: resort leaderboard for a day, top 100 by vertical. Target < 100 ms.
SELECT skier_id, sum(vertical) AS vertical
FROM swipes
WHERE resort_id = $1 AND day_id = $2
GROUP BY skier_id
ORDER BY vertical DESC
LIMIT 100;

-- Q3: resorts a skier visited, with last activity. Target < 50 ms.
SELECT resort_id, max(ts) AS last_activity
FROM swipes
WHERE skier_id = $1
GROUP BY resort_id;

-- Q4: unique skiers active in [start, end], both ends included (as in MetricsServlet). Target < 500 ms.
-- Written as count(*) over SELECT DISTINCT, not count(DISTINCT skier_id): Postgres then uses a
-- hash aggregate instead of walking the skier index row by row. Measured on 1M rows (whole-test
-- window, local Docker): ~120-180 ms instead of ~300-450 ms.
SELECT count(*) AS active_skiers
FROM (SELECT DISTINCT skier_id FROM swipes WHERE ts >= $1 AND ts <= $2) s;

-- ---------------------------------------------------------------------------
-- Analytics (run once after the load test, for the metrics API)
-- ---------------------------------------------------------------------------

-- Swipes per minute
SELECT date_trunc('minute', ts) AS minute, count(*) AS swipes
FROM swipes
GROUP BY 1
ORDER BY 1;

-- Swipes per second: peak and average
SELECT max(n) AS peak_per_sec, avg(n) AS avg_per_sec
FROM (SELECT count(*) AS n FROM swipes GROUP BY date_trunc('second', ts)) s;

-- Most active skiers: top N by vertical across all resorts and days
SELECT skier_id, sum(vertical) AS vertical, count(*) AS runs
FROM swipes
GROUP BY skier_id
ORDER BY vertical DESC
LIMIT $1;

-- Most active resorts: top N by swipes
SELECT resort_id, count(*) AS swipes, count(DISTINCT skier_id) AS skiers
FROM swipes
GROUP BY resort_id
ORDER BY swipes DESC
LIMIT $1;

-- Skier participation: how many skiers did 1, 2, 3, ... runs
SELECT runs, count(*) AS skiers
FROM (SELECT skier_id, count(*) AS runs FROM swipes GROUP BY skier_id) s
GROUP BY runs
ORDER BY runs;
