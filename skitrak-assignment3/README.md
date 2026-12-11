# SkiTrak Assignment 3: Persistence, Stats and Analytics
In this assignment I added a PostgreSQL database behind to my implementation of Assignment 2, so every swipe is stored. I also added a stats API for one skier and a metrics API that runs the core and analytics queries.

The design and the test results are in `SkiTrak_A3_Design_Document.pdf`. How I used AI is in `AI_USAGE.md`.

## How it works

1. The client sends swipes to four servers behind a load balancer.
2. A server checks the swipe and publishes it to RabbitMQ. There is one queue per resort.
3. The consumer reads the queues. It updates the leaderboard in memory and passes each swipe to a writer thread.
4. A writer thread inserts the swipes into PostgreSQL in batches. The consumer acks a swipe only after its batch is committed.
5. `GET /skiers/{skierID}/stats` and `GET /metrics` read from the database.

## Folders

| Folder | What is in it |
| --- | --- |
| `server-v2/` | The ingest server (Tomcat). It has the swipe POST, the WebSocket leaderboard, the stats API, the metrics API and the rate limiter. |
| `consumer-v3/` | The consumer. It has the leaderboard, the writer threads, the circuit breaker and the dead-letter handling. |
| `client-part2/` | The load test client. After a run it waits for the queues to empty and calls `/metrics`. |
| `database/` | `schema.sql` (one table and three indexes) and `queries.sql` (the core and analytics queries). |
| `deployment/` | Setup scripts for RabbitMQ, PostgreSQL, the servers, the consumer and the load balancer. |
| `monitoring/` | `queue_monitor.py` for queue depth and `db_monitor.py` for database metrics. |
| `load-tests/` | The batch size configs, the script that runs them, and the results of all tests. |
| `screenshots/` | Screenshots of the tests. |
| `transcripts a3.txt` | My Claude Code transcript. |

## Build

I used Java 11 and Maven.

```bash
(cd server-v2 && mvn package)      # target/skitrak.war
(cd consumer-v3 && mvn package)    # target/skitrak-consumer-v3.jar
(cd client-part2 && mvn package)   # target/client-part2.jar
```

## Deploy

I used EC2 instances in one VPC: 4 servers, 1 RabbitMQ, 1 consumer, 1 PostgreSQL and 1 client. Passwords are passed as environment variables and are not stored in this repository.

1. **RabbitMQ.** On the RabbitMQ instance: `RABBIT_PASS='...' bash rabbitmq-setup.sh`
2. **PostgreSQL.** Copy `deployment/postgres-setup.sh` and `database/schema.sql` to the database instance. Then run `DB_PASS='...' bash postgres-setup.sh`. It installs PostgreSQL 16, creates the `skitrak` user and database, and runs the schema.
3. **Servers.** From my laptop:

```bash
KEY=~/key.pem RABBIT_HOST=<rabbit-private-ip> RABBIT_PASS='...' \
DB_URL=jdbc:postgresql://<db-private-ip>:5432/skitrak DB_PASS='...' \
bash deployment/deploy-servers.sh <server-ip> <server-ip> <server-ip> <server-ip>
```

   Add `RATE_LIMIT_PER_SERVER=1400` to turn on the rate limiter. The default is 0, which means no limit.
4. **Consumer.** Copy the jar to `/opt/skitrak/`, copy `deployment/consumer.env.example` to `/etc/skitrak/consumer.env` and fill it in, and install `deployment/skitrak-consumer.service`. The steps are at the top of the service file.
5. **Load balancer.** `deployment/alb-setup.sh` has the commands from Assignment 2.

## API

| Request | What it does |
| --- | --- |
| `POST /skitrak/skiers/{resortID}/seasons/{seasonID}/days/{dayID}/skiers/{skierID}` | Sends one swipe. Returns 201, or 429 when the rate limit is reached. |
| `GET /skitrak/skiers/{skierID}/stats` | Returns the total runs, total vertical and favorite lift of a skier, per resort and day. |
| `GET /skitrak/metrics` | Runs the four core queries and five analytics queries and returns the results with the time of each query. |
| `GET /skitrak/health` | Health check for the load balancer. |
| WebSocket `/skitrak/leaderboard/{resortID}` | Pushes the top 10 of a resort. |

## Run the tests

Start the two monitors first:

```bash
RABBIT_USER=skitrak RABBIT_PASS='...' python3 monitoring/queue_monitor.py <rabbit-host> 5 queue_metrics.csv
python3 db_monitor.py 5 db_metrics.csv    # on the database instance
```

Then run a test from the client instance:

```bash
cd load-tests
CONFIGS="baseline" CONSUMER_HOST=<consumer-ip> DB_HOST=<db-ip> SSH_KEY=~/key.pem \
ALB_URL=http://<alb-dns>/skitrak RABBIT_URL=http://<rabbit-ip>:15672 \
RABBIT_USER=skitrak RABBIT_PASS='...' bash run-batch-tests.sh
```

`CONFIGS` picks the files in `load-tests/batch-size/`. `TOTAL` and `THREADS` change the load. The script empties the `swipes` table before each run. More details are in `load-tests/README.md`.

## Results

| Test | Result |
| --- | --- |
| Batch size | I chose a batch of 100 with a 500 ms flush interval. |
| Baseline, 500,000 swipes | 6,406 swipes/s, 0 failed, write latency p99 9.0 ms |
| Stress, 1,000,000 swipes | 7,034 swipes/s, 0 failed, write latency p99 11.3 ms |
| Database outage, 60 s | 1,000,000 swipes sent, 1,000,000 stored |
| Endurance, 33 minutes at 80% load | 10.5 million swipes, 0 failed |

The bottleneck is RabbitMQ, the same as in Assignment 2. The result files are in `load-tests/results/`.
