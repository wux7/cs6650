import java.util.List;

/**
 * Helper methods for the mean, median and percentiles of a sorted list of latencies.
 */
public class Stats {
    private static final double PERCENT=100.0;

    /**
     * @param sorted sorted list of values
     * @return mean of the values
     */
    public static double mean(List<Long> sorted) {
        long sum = 0;
        for (long value : sorted) {
            sum += value;
        }
        return (double) sum / sorted.size();
    }

    /**
     * Computes a percentile with the nearest-rank method.
     *
     * @param sorted sorted list of values
     * @param p      percentile, for example 95 or 99
     * @return value at the percentile
     */
    public static long percentile(List<Long> sorted, double p) {
        int index = (int) Math.ceil(p / PERCENT * sorted.size()) - 1;
        index = Math.max(0, Math.min(index, sorted.size() - 1));
        return sorted.get(index);
    }

    /**
     * @param sorted sorted list of values
     * @return median of the values
     */
    public static double median(List<Long> sorted) {
        int n = sorted.size();
        if (n % 2 == 1) {
            return sorted.get(n / 2);
        }
        return (sorted.get(n / 2 - 1) + sorted.get(n / 2)) / 2.0;
    }
}
