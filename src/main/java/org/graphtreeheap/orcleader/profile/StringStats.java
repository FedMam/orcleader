package org.graphtreeheap.orcleader.profile;

import java.util.List;

/**
 * Shape and length statistics for STRING and BINARY columns.
 *
 * @param lengthBuckets counts of values with length &lt;=8, &lt;=16, &lt;=32,
 *                      &lt;=64, and &gt;64 bytes
 */
public record StringStats(
        int minLength,
        int maxLength,
        double avgLength,
        int p50Length,
        int p90Length,
        int p99Length,
        List<Long> lengthBuckets,
        int commonPrefixLength,
        double avgAdjacentCommonPrefix,
        double asciiRatio,
        double uuidRatio,
        double urlRatio,
        double jsonRatio,
        double numericRatio,
        double idRatio) {
}
