-- SkiTrak A3 schema: one table of raw swipes.
-- Every query aggregates from these rows at read time. There are no summary tables,
-- so the only thing a redelivered message could double-count is a row, and the
-- primary key stops that.
--
-- Safe to run more than once.

CREATE TABLE IF NOT EXISTS swipes (
  event_id  uuid        PRIMARY KEY,   -- made by the client, reused on retries: the idempotency key
  skier_id  int         NOT NULL,
  resort_id smallint    NOT NULL,
  day_id    smallint    NOT NULL,
  lift_id   smallint    NOT NULL,
  vertical  int         NOT NULL,
  ts        timestamptz NOT NULL       -- the ingest server's "timestamp" field
);

-- Q1 (skier stats) and Q3 (resorts visited): about 10 rows per skier, so a plain
-- index plus heap fetches is enough.
CREATE INDEX IF NOT EXISTS swipes_skier
  ON swipes (skier_id);

-- Q2 (resort leaderboard): covering index, so the GROUP BY skier_id runs as an
-- index-only scan over one resort/day without touching the table.
CREATE INDEX IF NOT EXISTS swipes_resort_day
  ON swipes (resort_id, day_id, skier_id) INCLUDE (vertical);

-- Q4 (active skiers in a window): covering index, range scan on ts.
CREATE INDEX IF NOT EXISTS swipes_ts
  ON swipes (ts) INCLUDE (skier_id);
