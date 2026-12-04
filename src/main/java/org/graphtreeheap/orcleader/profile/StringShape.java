package org.graphtreeheap.orcleader.profile;

/** Heuristic classification of a string-like column. */
public enum StringShape {
    UUID,
    URL,
    JSON,
    NUMERIC_STRING,
    ENUM,
    ID,
    TEXT,
    BINARY,
    EMPTY
}
