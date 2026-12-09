import java.util.UUID;

// One lift swipe. Body sent to the server is {"time":..,"liftID":..,"eventId":..}
public class SwipeEvent {
    public final int skierID;
    public final int resortID;
    public final int liftID;
    public final int seasonID;
    public final int dayID;
    public final int time;
    // made once per swipe and sent unchanged on every retry, so the consumer can drop duplicates
    public final String eventId = UUID.randomUUID().toString();

    public SwipeEvent(int skierID, int resortID, int liftID, int seasonID, int dayID, int time) {
        this.skierID = skierID;
        this.resortID = resortID;
        this.liftID = liftID;
        this.seasonID = seasonID;
        this.dayID = dayID;
        this.time = time;
    }

    public String path() {
        return "/skiers/" + resortID + "/seasons/" + seasonID + "/days/" + dayID + "/skiers/" + skierID;
    }

    public String body() {
        return "{\"time\":" + time + ",\"liftID\":" + liftID + ",\"eventId\":\"" + eventId + "\"}";
    }
}
