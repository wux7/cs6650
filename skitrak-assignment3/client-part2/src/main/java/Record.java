// One row of the per-swipe CSV
public class Record {
    public final long startTime;   // epoch ms before send
    public final long endTime;     // epoch ms when response came back
    public final int statusCode;
    public final int resortID;

    public Record(long startTime, long endTime, int statusCode, int resortID) {
        this.startTime = startTime;
        this.endTime = endTime;
        this.statusCode = statusCode;
        this.resortID = resortID;
    }

    public long latency() {
        return endTime - startTime;
    }
}
