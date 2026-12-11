import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Single producer thread. Puts all swipes into an unbounded queue, so it never
 * blocks itself, and it is much faster than the network so senders never wait on it.
 */
public class SwipeGenerator implements Runnable {

    private final BlockingQueue<SwipeEvent> queue;
    private final int total;
    private final int numResorts;
    private final int seasonID;
    private final int dayID;

    public SwipeGenerator(BlockingQueue<SwipeEvent> queue, int total, int numResorts, int seasonID, int dayID) {
        this.queue = queue;
        this.total = total;
        this.numResorts = numResorts;
        this.seasonID = seasonID;
        this.dayID = dayID;
    }

    @Override
    public void run() {
        ThreadLocalRandom rand = ThreadLocalRandom.current();
        for (int i = 0; i < total; i++) {
            SwipeEvent e = new SwipeEvent(
                    rand.nextInt(1, 100001),        // skierID
                    rand.nextInt(1, numResorts + 1), // resortID
                    rand.nextInt(1, 41),            // liftID
                    seasonID,
                    dayID,
                    rand.nextInt(1, 361));          // time
            queue.offer(e); // unbounded queue -> offer always succeeds immediately
        }
    }
}
