package org.graphtreeheap.orcleader.table;

import java.util.Map;

/** A contiguous sample interval. Negative source coordinates mean unavailable. */
public record SampleWindow(int sampleStart, int rows, long sourceRowStart,
                           long sourceByteStart, int sourceUnit, String kind) {
    public Map<String, Object> toMap() {
        return Map.of("sampleStart", sampleStart, "rows", rows, "sourceRowStart", sourceRowStart,
                "sourceByteStart", sourceByteStart, "sourceUnit", sourceUnit, "kind", kind);
    }
}
