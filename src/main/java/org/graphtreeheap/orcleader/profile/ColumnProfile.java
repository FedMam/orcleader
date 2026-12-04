package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.table.ColumnType;

import java.util.List;

/**
 * Per-column statistics collected from a bounded, contiguous sample.
 *
 * <p>Distinct counts are exact while the exact frequency map fits the profiler
 * budget; otherwise they come from HyperLogLog and {@code distinctExact} is
 * false. The same caveat applies to entropy, but entropy is still derived from
 * the exact map whenever possible.
 */
public record ColumnProfile(
        String name,
        ColumnType type,
        int rows,
        int nonNullCount,
        int nullCount,
        double nullRatio,
        long distinctCount,
        boolean distinctExact,
        double distinctRatio,
        String min,
        String max,
        List<ValueFrequency> topValues,
        double top1Share,
        double valueEntropyBits,
        boolean entropyExact,
        SortednessStats sortedness,
        RunLengthStats runLengths,
        StringShape stringShape,
        StringStats stringStats,
        NumericStats numericStats,
        String status) {
}
