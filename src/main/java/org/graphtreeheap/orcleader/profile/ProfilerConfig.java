package org.graphtreeheap.orcleader.profile;

/**
 * Knobs for the column profiler.
 *
 * @param topK            frequent values and deltas reported per column
 * @param windowSize      row window used for local sortedness
 * @param maxExactDistinct per-column cap on the exact frequency map
 * @param maxExactTotal   whole-table cap, divided across columns
 */
public record ProfilerConfig(int topK, int windowSize, int maxExactDistinct, int maxExactTotal) {

    public static final int DEFAULT_TOP_K = 5;
    public static final int DEFAULT_WINDOW_SIZE = 1024;
    public static final int DEFAULT_MAX_EXACT_DISTINCT = 50_000;
    public static final int DEFAULT_MAX_EXACT_TOTAL = 4_000_000;

    public ProfilerConfig {
        if (topK < 1) {
            throw new IllegalArgumentException("topK must be positive: " + topK);
        }
        if (windowSize < 1) {
            throw new IllegalArgumentException("windowSize must be positive: " + windowSize);
        }
        if (maxExactDistinct < 1) {
            throw new IllegalArgumentException("maxExactDistinct must be positive: " + maxExactDistinct);
        }
        if (maxExactTotal < 1) {
            throw new IllegalArgumentException("maxExactTotal must be positive: " + maxExactTotal);
        }
    }

    public static ProfilerConfig defaults() {
        return new ProfilerConfig(DEFAULT_TOP_K, DEFAULT_WINDOW_SIZE,
                DEFAULT_MAX_EXACT_DISTINCT, DEFAULT_MAX_EXACT_TOTAL);
    }

    public int exactDistinctLimit(int columnCount) {
        int share = maxExactTotal / Math.max(1, columnCount);
        return Math.max(64, Math.min(maxExactDistinct, share));
    }
}
