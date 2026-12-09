/**
 * Represents one lift swipe of a skier.
 * The body sent to the server is {"time":..,"liftID":..}, and the IDs go in the URL path.
 */
public class SwipeEvent {
    private final int skierID;
    private final int resortID;
    private final int liftID;
    private final int seasonID;
    private final int dayID;
    private final int time;

    /**
     * Constructs a new swipe event.
     *
     * @param skierID  identifier of the skier
     * @param resortID identifier of the resort
     * @param liftID   identifier of the lift
     * @param seasonID season of the swipe
     * @param dayID    day of the swipe
     * @param time     minutes into the ski day
     */
    public SwipeEvent(int skierID, int resortID, int liftID, int seasonID, int dayID, int time) {
        this.skierID = skierID;
        this.resortID = resortID;
        this.liftID = liftID;
        this.seasonID = seasonID;
        this.dayID = dayID;
        this.time = time;
    }

    /**
     * @return URL path of this swipe, starting with /skiers
     */
    public String getPath() {
        return "/skiers/" + resortID + "/seasons/" + seasonID + "/days/" + dayID + "/skiers/" + skierID;
    }

    /**
     * @return JSON body of this swipe
     */
    public String getBody() {
        return "{\"time\":" + time + ",\"liftID\":" + liftID + "}";
    }

    //Getters

    /**
     * @return identifier of the skier
     */
    public int getSkierID() {
        return skierID;
    }

    /**
     * @return identifier of the resort
     */
    public int getResortID() {
        return resortID;
    }

    /**
     * @return identifier of the lift
     */
    public int getLiftID() {
        return liftID;
    }

    /**
     * @return season of the swipe
     */
    public int getSeasonID() {
        return seasonID;
    }

    /**
     * @return day of the swipe
     */
    public int getDayID() {
        return dayID;
    }

    /**
     * @return minutes into the ski day
     */
    public int getTime() {
        return time;
    }
}
