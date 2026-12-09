# SkiTrak A2

This is my CS6650 Assignment 2. I split the A1 server into three parts. Servers receive swipes behind an AWS ALB, RabbitMQ buffers the swipes, and one consumer computes the leaderboards. The consumer sends each leaderboard back to every server through a RabbitMQ fanout exchange, and each server pushes it to its WebSocket clients.

## Folders

| Folder / file | What it is |
|---|---|
| `server-v2/` | The Tomcat server. It receives swipes, publishes them to RabbitMQ, and pushes leaderboards to WebSocket clients. |
| `consumer/` | The consumer. It reads one queue for each resort, adds up the skier totals, and sends out the top skiers. |
| `client-part2/` | The load test client. It sends the swipes, opens one WebSocket for each resort, and saves the results to CSV files. |
| `deployment/` | Scripts to set up RabbitMQ and the ALB, deploy the servers, and run the consumer with systemd. |
| `monitoring/` | A script that reads queue depth and message rates from RabbitMQ and saves them to a CSV file. |
| `results/` | The test data for the 1, 2 and 4 server tests and the failover test. |
| `screenshots/` | Screenshots of the client output, the RabbitMQ console, the ALB and CloudWatch. |
| `Claude Tanscript.txt` | The transcript of my AI code generation session. |
| `A2_Design_Document.pdf` | The design document. Part 1 is the architecture and part 2 is the test results. |
| `AI_USAGE.md` | My AI usage reflection. |

## Build

I used Java 11 and Tomcat 9. Each part is built with Maven:

```bash
cd server-v2 && mvn package      # target/skitrak.war
cd consumer && mvn package       # target/skitrak-consumer.jar
cd client-part2 && mvn package   # target/client-part2.jar
```

## Run

1. Set up RabbitMQ on its own EC2 instance:
   `RABBIT_PASS='...' bash deployment/rabbitmq-setup.sh`
2. Deploy the WAR to the servers from your own machine:
   `KEY=<key.pem> RABBIT_HOST=<rabbit-private-ip> RABBIT_PASS='...' bash deployment/deploy-servers.sh <server-ip> ...`
3. Copy the consumer jar to `/opt/skitrak/`, fill in `deployment/consumer.env.example` as `/etc/skitrak/consumer.env`, and install `deployment/skitrak-consumer.service` with systemd.
4. Fill in the VPC, subnets, security group and instance IDs at the top of `deployment/alb-setup.sh`, then run it to create the ALB.
5. Run the client on its own EC2 instance:
   `java -Dtotal=500000 -jar target/client-part2.jar http://<alb-dns>/skitrak 128 10 results`
6. Run the queue monitor during the test:
   `RABBIT_PASS='...' python3 monitoring/queue_monitor.py <rabbit-host> 5 out.csv`
