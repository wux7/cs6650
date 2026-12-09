/**
 * Represents the request body of a lift swipe, for example {"time": 217, "liftID": 21}.
 * Gson fills in the fields when it parses the JSON body.
 */
public class LiftRide {
    private Integer time;
    private Integer liftID;

    //Getters

    /**
     * @return minutes into the ski day when the swipe happened
     */
    public Integer getTime() {
        return time;
    }

    /**
     * @return identifier of the lift
     */
    public Integer getLiftID() {
        return liftID;
    }
}
