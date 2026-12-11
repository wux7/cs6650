import java.util.List;

/** small helper for mean / percentiles on a SORTED list */
public class Stats {

    public static double mean(List<Long> sorted) {
        long sum = 0;
        for (long v : sorted) sum += v;
        return (double) sum / sorted.size();
    }

    // nearest-rank percentile
    public static long percentile(List<Long> sorted, double p) {
        int idx = (int) Math.ceil(p / 100.0 * sorted.size()) - 1;
        idx = Math.max(0, Math.min(idx, sorted.size() - 1));
        return sorted.get(idx);
    }

    public static double median(List<Long> sorted) {
        int n = sorted.size();
        if (n % 2 == 1) return sorted.get(n / 2);
        return (sorted.get(n / 2 - 1) + sorted.get(n / 2)) / 2.0;
    }
}
