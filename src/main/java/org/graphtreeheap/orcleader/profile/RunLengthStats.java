package org.graphtreeheap.orcleader.profile;

/**
 * Run-length structure of the value stream. NULL is treated as its own value,
 * so a NULL gap is a run boundary.
 */
public record RunLengthStats(
        long runs,
        int rows,
        double averageRunLength,
        long maxRunLength) {
}
