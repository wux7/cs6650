# AI Usage Reflection

I used Claude for four parts of this assignment. First, I asked it for design suggestions, such as how to split swipe generation from sending, how to reuse HTTP connections, and how to measure the warmup phase separately. Second, I used it to check my server implementation. Third, I used it to implement my design for client part 1 and part 2, including the retry with backoff, the WebSocket reconnect, and the latency CSV and percentile code. Last, I used it to run the tests and analyze the results.

## Suggestions I accepted

1. One generator thread and an unbounded queue. Generating a swipe takes microseconds, but sending it takes milliseconds, so one generator thread is always far ahead of the senders. With an unbounded LinkedBlockingQueue the generator never blocks, and the sender threads never wait for new swipes. I accepted this because it meets the requirement that sending is never blocked by generation, with very little code.
2. One shared HttpClient with keep-alive. All sender threads share one HttpClient, so each thread opens its connection once and reuses it. Without this, every request would pay for a new TCP handshake. I accepted it because my single thread test showed the first request took 72ms and the next ones took about 21ms, so the handshake cost is large.

## Suggestions I corrected

1. The cause of the failed swipes. My first runs had thousands of failed swipes, and the throughput dropped to 0 for about 40 seconds at a time. The AI first guessed that the t2.micro had used up its CPU credits. I checked CloudWatch, and the credit balance stayed around 43 and the CPU was almost idle, so this was wrong. Then it guessed that my Mac ran out of ports, but netstat showed only 150 TIME_WAIT connections and 22 connections stuck in SYN_SENT, so this was wrong too. Before changing anything, I ran the test again without changes to make sure the problem could be reproduced, and I asked the AI to add progress output every 10 seconds and an error count by type, so I could see when and why requests failed. The real cause was that Tomcat closes a keep-alive connection after 100 requests by default, so the client kept opening new connections and some of them got stuck. After I set maxKeepAliveRequests=-1, every run had 0 failures.
2. The 32 thread result. When the AI made the table to compare the Little's Law prediction with the measured throughput, it used the warmup phase as the 32 thread result. I noticed that my only full 32 thread run was before the Tomcat fix and had 3634 failures, and the warmup is only 32,000 swipes. So I ran 32 threads again after the fix, and all rows in the table were measured under the same condition.

## Something the AI got wrong

The AI first explained the gap between the Little's Law prediction and the measured throughput by saying the t2.micro has only 1 vCPU, so requests queue on the server. I checked CloudWatch during the 128 thread run, and the server CPU was only about 15% to 25%, so the server was not the bottleneck. I worked out the gap myself with Little's Law: the throughput stayed around 1450 swipes per second, while the time per request went from 20.65ms with one thread to 87ms with 128 threads, so more threads only made requests wait longer. Since the server was not busy, the requests were most likely waiting on my home network or in the client
