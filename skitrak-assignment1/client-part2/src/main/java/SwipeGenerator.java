import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Single producer thread that generates random swipes.
 * It puts all swipes into an unbounded queue, so it never blocks, and it is much
 * faster than the network, so the sender threads never wait for it.
 */
public class SwipeGenerator implements Runnable {
    private static final int MIN_ID=1;
    private static final int MAX_SKIER_ID=100000;
    private static final int MAX_LIFT_ID=40;
    private static final int MAX_TIME=360;

    private final BlockingQueue<SwipeEvent> queue;
    private final int total;
    private final int numResorts;
    private final int seasonID;
    private final int dayID;

    /**
     * Constructs a new swipe generator.
     *
     * @param queue      shared queue that the sender threads take swipes from
     * @param total      number of swipes to generate
     * @param numResorts number of resorts, resort IDs go from 1 to numResorts
     * @param seasonID   season of every swipe
     * @param dayID      day of every swipe
     */
    public SwipeGenerator(BlockingQueue<SwipeEvent> queue, int total, int numResorts, int seasonID, int dayID) {
        this.queue = queue;
        this.total = total;
        this.numResorts = numResorts;
        this.seasonID = seasonID;
        this.dayID = dayID;
    }

    /**
     * Generates all swipes with random skier, resort, lift and time, and puts them into the queue.
     */
    @Override
    public void run() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        for (int i = 0; i < total; i++) {
            int skierID = random.nextInt(MIN_ID, MAX_SKIER_ID + 1);
            int resortID = random.nextInt(MIN_ID, numResorts + 1);
            int liftID = random.nextInt(MIN_ID, MAX_LIFT_ID + 1);
            int time = random.nextInt(MIN_ID, MAX_TIME + 1);
            SwipeEvent event = new SwipeEvent(skierID, resortID, liftID, seasonID, dayID, time);

            //The queue is unbounded, so offer always succeeds right away
            queue.offer(event);
        }
    }
}
