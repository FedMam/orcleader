package org.graphtreeheap.orcleader.convert;

import java.nio.file.Path;

/** Separate bounds for retained output rows, native decode groups and footer cardinality. */
public record ConversionOptions(long maxGroupBytes, long maxDecodeGroupBytes, int maxColumnChunks, Path csvSchema) {
    public ConversionOptions {
        if (maxGroupBytes < 1 || maxDecodeGroupBytes < 1 || maxColumnChunks < 1) throw new IllegalArgumentException("invalid conversion limits");
    }
    public static ConversionOptions defaults() { return new ConversionOptions(64L << 20, 128L << 20, 16384, null); }
}
