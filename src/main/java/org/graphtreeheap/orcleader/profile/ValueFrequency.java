package org.graphtreeheap.orcleader.profile;

/** One frequent value and its share of the non-null sample. */
public record ValueFrequency(String value, long count, double share) {
}
