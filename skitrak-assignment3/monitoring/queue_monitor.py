#!/usr/bin/env python3
"""
Polls the RabbitMQ management API and appends queue depth and rates to a CSV.
Uses only the Python standard library.

Usage:
  RABBIT_USER=skitrak RABBIT_PASS='...' python3 queue_monitor.py <rabbit-host> [interval-seconds] [out.csv]
  (defaults: 5 seconds, queue_metrics.csv). Stop with Ctrl-C.

One row per queue per poll, plus a row named "resorts_total" that sums resort.1..resort.10:
  time, queue, messages, ready, unacked, publish_rate, deliver_rate, ack_rate
messages = ready + unacked (the depth the < 1000 target refers to). Rates are messages/s as
RabbitMQ computes them over its own 5 s sample window, so polling faster than 5 s adds nothing.
"""
import base64
import csv
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone

FIELDS = ["time", "queue", "messages", "ready", "unacked", "publish_rate", "deliver_rate", "ack_rate"]


def fetch_queues(host, user, password):
    req = urllib.request.Request(f"http://{host}:15672/api/queues/%2F")
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    req.add_header("Authorization", "Basic " + token)
    with urllib.request.urlopen(req, timeout=5) as res:
        return json.load(res)


def rate(queue, stat):
    # message_stats is missing until a queue has seen traffic
    return queue.get("message_stats", {}).get(stat + "_details", {}).get("rate", 0.0)


def to_rows(queues, now):
    rows = []
    for q in sorted(queues, key=lambda q: q["name"]):
        rows.append({
            "time": now,
            "queue": q["name"],
            "messages": q.get("messages", 0),
            "ready": q.get("messages_ready", 0),
            "unacked": q.get("messages_unacknowledged", 0),
            "publish_rate": round(rate(q, "publish"), 1),
            "deliver_rate": round(rate(q, "deliver_get"), 1),
            "ack_rate": round(rate(q, "ack"), 1),
        })
    resorts = [r for r in rows if r["queue"].startswith("resort.")]
    total = {"time": now, "queue": "resorts_total"}
    for f in FIELDS[2:]:
        total[f] = round(sum(r[f] for r in resorts), 1)
    rows.append(total)
    return rows


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    host = sys.argv[1]
    interval = float(sys.argv[2]) if len(sys.argv) > 2 else 5
    out = sys.argv[3] if len(sys.argv) > 3 else "queue_metrics.csv"
    user = os.environ.get("RABBIT_USER", "skitrak")
    password = os.environ.get("RABBIT_PASS")
    if not password:
        sys.exit("set RABBIT_PASS")

    new_file = not os.path.exists(out)
    with open(out, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        if new_file:
            writer.writeheader()
        print(f"polling {host} every {interval:g} s -> {out} (Ctrl-C to stop)")
        while True:
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            try:
                rows = to_rows(fetch_queues(host, user, password), now)
                writer.writerows(rows)
                f.flush()
                t = rows[-1]
                print(f"{now}  depth={t['messages']}  publish={t['publish_rate']}/s  ack={t['ack_rate']}/s")
            except Exception as e:  # keep polling through broker restarts
                print(f"{now}  poll failed: {e}", file=sys.stderr)
            time.sleep(interval)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
