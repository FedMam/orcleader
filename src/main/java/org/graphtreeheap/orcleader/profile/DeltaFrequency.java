package org.graphtreeheap.orcleader.profile;

/** One frequent delta and its share of all adjacent deltas. */
public record DeltaFrequency(String value, long count, double share) {
}
