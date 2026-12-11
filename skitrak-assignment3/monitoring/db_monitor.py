#!/usr/bin/env python3
"""
Polls PostgreSQL and the database instance, and appends one row per poll to a CSV.
Uses only the Python standard library and psql. Run it ON the database instance.

Usage:
  python3 db_monitor.py [interval-seconds] [out.csv]
  (defaults: 5 seconds, db_metrics.csv). Stop with Ctrl-C.
  Connects with `sudo -u postgres psql` (no password needed). Override with PSQL, e.g.
  PSQL="docker exec skitrak-pg-test psql -U postgres". DB_NAME defaults to skitrak.

Columns:
  tps               transactions per second (each batch insert or stats/metrics query is one;
                    used as "queries/s" because pg_stat_statements is not installed)
  rows_inserted_s   rows inserted per second
  buffer_hit_pct    share of block reads served from shared buffers during the interval
  connections       open connections to the database (this monitor's own not counted)
  active            of those, running a query right now
  lock_waiters      queries waiting for a lock right now
  max_lock_wait_ms  how long the longest of those has been waiting
  deadlocks         deadlocks during the interval
  db_size_mb        size of the database on disk (watch it in the endurance test)
  disk_read_mb_s, disk_write_mb_s, cpu_pct, mem_used_pct
                    the whole instance, from /proc (blank where /proc doesn't exist)
Rates need two polls, so the first row has them blank.
"""
import csv
import os
import re
import shlex
import subprocess
import sys
import time
from datetime import datetime, timezone

FIELDS = ["time", "tps", "rows_inserted_s", "buffer_hit_pct", "connections", "active", "lock_waiters",
          "max_lock_wait_ms", "deadlocks", "db_size_mb", "disk_read_mb_s", "disk_write_mb_s", "cpu_pct",
          "mem_used_pct"]

# Counters are cumulative since the server started; rates come from the difference between polls.
QUERY = """
SELECT d.xact_commit + d.xact_rollback, d.tup_inserted, d.blks_hit, d.blks_read, d.deadlocks,
       count(a.pid),
       count(a.pid) FILTER (WHERE a.state = 'active'),
       count(a.pid) FILTER (WHERE a.wait_event_type = 'Lock'),
       coalesce(max(extract(epoch FROM now() - a.query_start) * 1000)
                FILTER (WHERE a.wait_event_type = 'Lock'), 0)::bigint,
       pg_database_size(d.datname)
FROM pg_stat_database d
LEFT JOIN pg_stat_activity a ON a.datid = d.datid AND a.pid <> pg_backend_pid()
WHERE d.datname = current_database()
GROUP BY d.datname, d.xact_commit, d.xact_rollback, d.tup_inserted, d.blks_hit, d.blks_read, d.deadlocks
"""

DISK = re.compile(r"^(nvme\d+n\d+|xvd[a-z]+|sd[a-z]+)$")  # whole disks, not partitions


def postgres(psql, db):
    cmd = shlex.split(psql) + ["-X", "-q", "-tA", "-F,", "-d", db, "-c", QUERY]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=10, check=True).stdout.strip()
    (tx, inserted, hit, read, deadlocks, conns, active, waiters, max_wait, size) = map(int, out.split(","))
    return dict(tx=tx, inserted=inserted, hit=hit, read=read, deadlocks=deadlocks, connections=conns,
                active=active, lock_waiters=waiters, max_lock_wait_ms=max_wait, size=size)


def instance():
    """Disk sectors, CPU ticks and memory from /proc, or {} if there is no /proc (e.g. macOS)."""
    try:
        sectors_read = sectors_written = 0
        with open("/proc/diskstats") as f:
            for line in f:
                p = line.split()
                if DISK.match(p[2]):
                    sectors_read += int(p[5])
                    sectors_written += int(p[9])
        with open("/proc/stat") as f:
            ticks = [int(x) for x in f.readline().split()[1:]]
        mem = {}
        with open("/proc/meminfo") as f:
            for line in f:
                k, v = line.split(":")
                mem[k] = int(v.split()[0])
    except OSError:
        return {}
    return dict(sectors_read=sectors_read, sectors_written=sectors_written,
                busy=sum(ticks) - ticks[3] - ticks[4], total=sum(ticks),  # idle + iowait don't count as busy
                mem_used_pct=round(100 * (1 - mem["MemAvailable"] / mem["MemTotal"]), 1))


def to_row(now, cur, prev, secs):
    row = {"time": now, "connections": cur["connections"], "active": cur["active"],
           "lock_waiters": cur["lock_waiters"], "max_lock_wait_ms": cur["max_lock_wait_ms"],
           "db_size_mb": round(cur["size"] / 2**20, 1), "mem_used_pct": cur.get("mem_used_pct", "")}
    if prev:
        blocks = (cur["hit"] - prev["hit"]) + (cur["read"] - prev["read"])
        row.update(tps=round((cur["tx"] - prev["tx"]) / secs, 1),
                   rows_inserted_s=round((cur["inserted"] - prev["inserted"]) / secs, 1),
                   buffer_hit_pct=round(100 * (cur["hit"] - prev["hit"]) / blocks, 2) if blocks else "",
                   deadlocks=cur["deadlocks"] - prev["deadlocks"])
        if "total" in cur and "total" in prev:  # sectors are 512 bytes
            row.update(disk_read_mb_s=round((cur["sectors_read"] - prev["sectors_read"]) * 512 / 2**20 / secs, 2),
                       disk_write_mb_s=round((cur["sectors_written"] - prev["sectors_written"]) * 512 / 2**20 / secs, 2),
                       cpu_pct=round(100 * (cur["busy"] - prev["busy"]) / max(cur["total"] - prev["total"], 1), 1))
    return row


def main():
    if len(sys.argv) > 1 and sys.argv[1] in ("-h", "--help"):
        sys.exit(__doc__)
    interval = float(sys.argv[1]) if len(sys.argv) > 1 else 5
    out = sys.argv[2] if len(sys.argv) > 2 else "db_metrics.csv"
    psql = os.environ.get("PSQL", "sudo -u postgres psql")
    db = os.environ.get("DB_NAME", "skitrak")

    new_file = not os.path.exists(out)
    with open(out, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        if new_file:
            writer.writeheader()
        print(f"polling database {db} every {interval:g} s -> {out} (Ctrl-C to stop)")
        prev, prev_t = None, None
        while True:
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            try:
                t = time.monotonic()
                cur = {**postgres(psql, db), **instance()}
                row = to_row(now, cur, prev, (t - prev_t) if prev_t else 0)
                writer.writerow(row)
                f.flush()
                print(f"{now}  tps={row.get('tps', '-')}  inserts/s={row.get('rows_inserted_s', '-')}"
                      f"  hit={row.get('buffer_hit_pct', '-')}%  conns={row['connections']}"
                      f" (active {row['active']})  lockwait={row['lock_waiters']}"
                      f"  cpu={row.get('cpu_pct', '-')}%  size={row['db_size_mb']}MB", flush=True)
                prev, prev_t = cur, t
            except Exception as e:  # keep polling through database restarts
                print(f"{now}  poll failed: {e}", file=sys.stderr)
                prev, prev_t = None, None
            time.sleep(interval)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
