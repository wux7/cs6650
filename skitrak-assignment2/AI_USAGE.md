# AI Usage Reflection

I made most design decisions myself and then used Claude Code to implement them: the channel pool, the server publish with confirms, the backplane in LeaderboardEndpoint, the consumer aggregation and top-N, the retry and DLQ logic, the ALB setup commands, and the deploy and monitoring scripts. I also worked with it many times to simplify the code, because the first versions had more classes and features than the spec needed. After implementation, I used Claude to help me run the tests and analyze the result I got from deployment on AWS.

Transcript of the code generation: `Claude Tanscript.txt`

## Suggestions I accepted

1. **One queue per resort.** A leaderboard only belongs to one resort, so with one queue per resort all swipes of a resort stay in order, and a slow resort does not block the others. I accepted this because the leaderboard only needs order inside one resort, not a global order.
2. **RabbitMQ fanout exchange as the backplane, no Redis.** Redis pub/sub would be a second system with its own connection and reconnect code. RabbitMQ is already in my system, so I only needed one more exchange. The cost is that leaderboard messages share the broker with swipes, and I accepted that cost.

## Suggestions I corrected

1. **Reusing the eventId on retries.** In the first version, if the publish succeeded but the confirm timed out, the server returned 503 and the client retried the same swipe with a new eventId. The consumer could not see that it was the same swipe, so it would be counted twice. I changed it so the client creates the eventId once per swipe and reuses it on every retry. I also made the server count confirm timeouts, so I can see how often this unknown case happens.
2. **Retry before the DLQ.** The first consumer sent every failed message straight to the dead letter queue, but the spec asks for retry logic. I changed it so validation errors go to the DLQ at once, and other errors are retried 3 times first.

## Something the AI got wrong

During testing, the throughput stopped growing at about 6,000 swipes/s with four servers. The AI first guessed the bottleneck was the consumer CPU. I checked CloudWatch, and the consumer CPU was only about 24% in the 5 minute average and it still had CPU credits, so the guess was wrong. The RabbitMQ instance was the busiest one, and every swipe needs a publish, a confirm, a delivery and an ack on that one broker. So I concluded that the broker is the most likely bottleneck. From this I learned to check the metrics before trusting an explanation.
