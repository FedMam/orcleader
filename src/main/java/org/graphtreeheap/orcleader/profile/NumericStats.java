package org.graphtreeheap.orcleader.profile;

import java.util.List;

/**
 * Numeric-shape and delta statistics.
 *
 * <p>{@code bitWidth} is the smallest signed two's-complement width that holds
 * every value (0 for an all-zero column, -1 when the concept does not apply).
 * Delta fields describe adjacent non-null values; NULLs are skipped.
 */
public record NumericStats(
        String min,
        String max,
        int bitWidth,
        long negativeCount,
        long zeroCount,
        long nanCount,
        long positiveInfinityCount,
        long negativeInfinityCount,
        long negativeZeroCount,
        long deltaCount,
        String deltaMin,
        String deltaMax,
        double deltaMeanAbs,
        double deltaPositiveRatio,
        double deltaNegativeRatio,
        double deltaZeroRatio,
        Double deltaEntropyBits,
        boolean deltaEntropyExact,
        List<DeltaFrequency> topDeltas) {
}
