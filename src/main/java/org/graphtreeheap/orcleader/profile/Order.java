package org.graphtreeheap.orcleader.profile;

/** Monotonic shape of a column, ignoring NULLs. */
public enum Order {
    INCREASING,
    NON_DECREASING,
    CONSTANT,
    DECREASING,
    NON_INCREASING,
    NONE,
    UNKNOWN
}
