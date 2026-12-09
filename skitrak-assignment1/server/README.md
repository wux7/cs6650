# Server (dummy)

One WAR, three endpoints, all in the same Tomcat 9:

| Endpoint | Class | Behavior |
|---|---|---|
| `POST /skiers/{resortID}/seasons/{seasonID}/days/{dayID}/skiers/{skierID}` | `SkierServlet` | validates path ints > 0, `time` 1–360, `liftID` 1–40 → `201` or `400` |
| `GET /health` | `HealthServlet` | `{"status":"UP"}` |
| `ws://.../leaderboard/{resortID}` | `LeaderboardEndpoint` | every 500 ms pushes a random top-5 with `serverTimestamp` to each subscriber; sessions removed on close/error |

Servlets use `@WebServlet` annotations, so there is no `web.xml`.

## Build

```bash
mvn package     # -> target/skitrak.war
```

## Deploy to EC2 (t2.micro, us-west-2)

1. Security group: inbound 8080 and 22 from my IP.
2. Install Java 11 + Tomcat 9 (same as Lab 1).
3. `scp -i key.pem target/skitrak.war ec2-user@<IP>:~` then
   `sudo cp ~/skitrak.war <tomcat>/webapps/` (mine is at `/opt/tomcat9`).
4. Tomcat unpacks it under context path `/skitrak`.

## Tomcat setting used for load testing

By default Tomcat closes a keep-alive connection after 100 requests, which forced the client to keep opening new connections and caused failures under load. In `conf/server.xml`, on the port-8080 `<Connector>`, add:

```xml
maxKeepAliveRequests="-1"
```

then restart Tomcat.

## Manual test

```bash
curl -i http://<IP>:8080/skitrak/health

curl -i -X POST http://<IP>:8080/skitrak/skiers/1/seasons/2026/days/1/skiers/123 \
     -H "Content-Type: application/json" -d '{"time":217,"liftID":21}'      # 201

curl -i -X POST http://<IP>:8080/skitrak/skiers/1/seasons/2026/days/1/skiers/123 \
     -H "Content-Type: application/json" -d '{"time":999,"liftID":21}'      # 400

wscat -c ws://<IP>:8080/skitrak/leaderboard/7    # prints a leaderboard every 500 ms
```
