package org.graphtreeheap.orcleader.bench;

import java.util.List;
import java.util.Map;

/** Explicit finite layouts for small-table experiments, not production defaults. */
public record WriteLayout(int rowGroupRows, int pageBytes, int dictionaryBytes,
                          long stripeBytes, int compressionBlockBytes, int rowIndexStride) {
    public WriteLayout {
        if (rowGroupRows < 1 || pageBytes < 64 || dictionaryBytes < 64 || stripeBytes < 1
                || compressionBlockBytes < 1 || (rowIndexStride != 0 && rowIndexStride < 1000)) {
            throw new IllegalArgumentException("invalid write layout");
        }
    }
    public static List<WriteLayout> defaults() {
        return List.of(new WriteLayout(1024, 4096, 4096, 64 * 1024, 4096, 1000),
                new WriteLayout(4096, 16384, 16384, 256 * 1024, 16384, 1000));
    }
    public Map<String, Object> toMap() {
        return Map.of("rowGroupRows", rowGroupRows, "pageBytes", pageBytes, "dictionaryBytes", dictionaryBytes,
                "stripeBytes", stripeBytes, "compressionBlockBytes", compressionBlockBytes,
                "rowIndexStride", rowIndexStride);
    }
}
