package org.graphtreeheap.orcleader.metadata;

import java.util.Objects;

/**
 * One leaf column as described by the file footer.
 *
 * @param path                 dotted path (equal to {@code name} for flat columns)
 * @param nestingDepth         0 for a top-level column
 * @param maxDefinitionLevel   Parquet definition level, or -1 when not applicable
 * @param maxRepetitionLevel   Parquet repetition level, or -1 when not applicable
 * @param valueCount           values/rows recorded in the footer
 * @param compressedBytes      on-disk bytes for the column chunks, or -1
 * @param uncompressedBytes    pre-compression bytes, or -1
 * @param statisticsNullCount  footer null count, or null when unavailable
 * @param statisticsDistinctCount footer distinct count, or null when unavailable
 */
public record ColumnMetadata(
        String name,
        String path,
        String physicalType,
        String logicalType,
        boolean nullable,
        boolean repeated,
        int nestingDepth,
        int maxDefinitionLevel,
        int maxRepetitionLevel,
        long valueCount,
        long compressedBytes,
        long uncompressedBytes,
        String encodings,
        String codec,
        boolean hasDictionary,
        String statisticsMin,
        String statisticsMax,
        Long statisticsNullCount,
        Long statisticsDistinctCount) {

    public ColumnMetadata {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(physicalType, "physicalType");
        logicalType = logicalType == null ? "" : logicalType;
        encodings = encodings == null ? "" : encodings;
        codec = codec == null ? "" : codec;
    }
}
