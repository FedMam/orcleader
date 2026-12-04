package org.graphtreeheap.orcleader.profile;

/**
 * Adjacent-pair order and run statistics.
 *
 * <p>Ratios are over adjacent non-null pairs. The longest runs count values,
 * not transitions, and NULLs do not break a run. The window fields measure the
 * same order locally, which catches data that is sorted inside partitions but
 * not across the whole file.
 */
public record SortednessStats(
        Order order,
        long comparisons,
        long increasing,
        long decreasing,
        long equal,
        long unordered,
        double increasingRatio,
        double decreasingRatio,
        double equalRatio,
        long longestIncreasingRun,
        long longestNonDecreasingRun,
        long longestDecreasingRun,
        long longestNonIncreasingRun,
        int windowSize,
        long windowComparisons,
        double windowIncreasingRatio,
        boolean locallySortedOnly) {
}
