# Draws the throughput-over-time line chart from results/throughput.csv
# usage: python3 plot_throughput.py [results/throughput.csv] [results/throughput.png]
import csv
import sys

import matplotlib.pyplot as plt

src = sys.argv[1] if len(sys.argv) > 1 else "results/throughput.csv"
out = sys.argv[2] if len(sys.argv) > 2 else "results/throughput.png"

xs, ys = [], []
with open(src) as f:
    for row in csv.DictReader(f):
        xs.append(int(row["secondsFromStart"]))
        ys.append(float(row["swipesPerSecond"]))

plt.figure(figsize=(9, 4.5))
plt.plot(xs, ys, marker="o")
plt.xlabel("Time since start (s)")
plt.ylabel("Swipes / second (10 s buckets)")
plt.title("SkiTrak ingest throughput over time")
plt.grid(True, alpha=0.3)
plt.tight_layout()
plt.savefig(out, dpi=150)
print("saved", out)
