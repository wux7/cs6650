# Thread count sweep (client-part1, 500K swipes each, after Tomcat keep-alive fix)

Single-thread RTT W = 20.65 ms (see single-thread.txt).

| Main threads | Warmup (32 thr) | Main phase | Failed | Total time | Predicted (L / W) |
|---|---|---|---|---|---|
| 32  | 1069/s | 1188/s | 0 | 423.7 s | 1550/s |
| 64  | 1094/s | 1400/s | 0 | 363.5 s | 3099/s |
| 128 | 1200/s | 1477/s | 0 | 343.6 s | 6198/s |

Before the fix (Tomcat default maxKeepAliveRequests=100):

| Main threads | Main phase | Failed |
|---|---|---|
| 32 | 539/s | 3634 |
| 64 | 391/s | 8731 |
