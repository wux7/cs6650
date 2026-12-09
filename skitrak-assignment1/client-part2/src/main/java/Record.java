/**
 * Represents one request attempt, one row of the per-swipe CSV.
 */
public class Record {
    private final long startTime;
    private final long endTime;
    private final int statusCode;
    private final int resortID;

    /**
     * Constructs a new record.
     *
     * @param startTime  time before the request was sent in milliseconds
     * @param endTime    time when the response came back in milliseconds
     * @param statusCode HTTP status code, or -1 for a network error
     * @param resortID   resort of the swipe
     */
    public Record(long startTime, long endTime, int statusCode, int resortID) {
        this.startTime = startTime;
        this.endTime = endTime;
        this.statusCode = statusCode;
        this.resortID = resortID;
    }

    /**
     * @return latency of the request in milliseconds
     */
    public long getLatency() {
        return endTime - startTime;
    }

    //Getters

    /**
     * @return time before the request was sent in milliseconds
     */
    public long getStartTime() {
        return startTime;
    }

    /**
     * @return time when the response came back in milliseconds
     */
    public long getEndTime() {
        return endTime;
    }

    /**
     * @return HTTP status code, or -1 for a network error
     */
    public int getStatusCode() {
        return statusCode;
    }

    /**
     * @return resort of the swipe
     */
    public int getResortID() {
        return resortID;
    }
}
