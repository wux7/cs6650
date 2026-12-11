# AI Usage Reflection

## Where I used AI

For most parts of the assignment I prompt Claude with my design asking for suggestions and what are tradeoffs for each, then I chose one, and asked it to implement my choice: the PostgreSQL schema and queries, the write-behind path in the consumer with one writer thread per resort, the ack after commit, the circuit breaker, the rebuild after a restart, `GET /skiers/{skierID}/stats`, `GET /metrics`, the rate limiter, and the setup, monitoring and load test scripts. I also asked it to revise the code or to make it simpler. At the end I asked it to review the whole project, and I fixed the problems that would have changed my test results.

I also used Claude to help me run the tests, read the results, and draft the performance report.

AI Transcript: `transcripts a3.txt`

Conversation link: https://claude.ai/code/cshk_013pU6xKqwQcfchH2oyiSo8zQGrgtVhTk7fPoJ12rM619K

## Suggestions I accepted

1. **Ack after the database commit.** In Assignment 2 the consumer acked right after the in-memory update. The AI pointed out that with a write buffer this would lose the buffered swipes in a crash, because RabbitMQ has already deleted them. I accepted acking after the commit. It gives at-least-once delivery, and the primary key on `event_id` makes a redelivered swipe harmless.
2. **Swipes wait in RabbitMQ when the circuit breaker is open.** The other option was to send every failed write to the dead-letter queue. I accepted waiting, because a database outage is temporary and the queue already keeps the swipes safe and in order. In my outage test the database was down for 60s and all 1,000,000 swipes were stored.

## Suggestions I rejected or corrected

1. **Four summary tables and materialized views.** The AI's first schema had a summary table for each query. I rejected it and chose one table of raw swipes with three indexes. Each summary table is one more place where a redelivered swipe could be counted twice, and one table was easier for me to understand and explain.
2. **Two locks and a timer in the writer.** The first writer used two locks, `tryLock`, a timer and a size trigger to make sure that only one flush ran per resort. I asked for a simpler way and changed it to one writer thread per resort with a `BlockingQueue`. One thread per resort gives the same guarantee without a lock.
3. **A second queue per resort for the leaderboard.** The AI offered this so the leaderboard keeps running when the database is down. I asked what it would cost. RabbitMQ was already my bottleneck in Assignment 2, and two queues would almost double its work for every swipe. I kept one queue and accepted that the leaderboard pauses during an outage.

## Something the AI got wrong

The AI set the default batch size to 500 from an estimate. My batch size tests showed that 100 was better. The database CPU was almost the same, but the queue depth stayed under 1,000 and a swipe was visible in about 0.2 s. I changed the setting to 100. The first rate limiter code also had a problem: the client gave up on a swipe after five 429 responses, so the limiter would have lost swipes. I found this when I asked for a review, and I had it fixed before the endurance test. From this I learned to measure a setting before I keep it.

## A decision I made myself

For the stats API the AI listed several options, such as reading from the consumer's memory or a hybrid. I chose to read only from the database, because the servers must stay stateless and any of the four servers must be able to answer. The cost is that `/stats` can be a little behind, about 0.3 s in my tests, and I wrote this tradeoff in the design document.
