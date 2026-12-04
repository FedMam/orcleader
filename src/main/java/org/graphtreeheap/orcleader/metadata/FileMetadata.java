package org.graphtreeheap.orcleader.metadata;

import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * File-level metadata read from a Parquet/ORC footer, or inferred from a CSV
 * sample when the format has no footer.
 */
public record FileMetadata(
        Path path,
        String format,
        long fileBytes,
        long rowCount,
        boolean rowCountExact,
        int rowGroups,
        String compression,
        String createdBy,
        String writerVersion,
        Map<String, String> properties,
        List<ColumnMetadata> columns) {

    public FileMetadata {
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(format, "format");
        compression = compression == null ? "" : compression;
        createdBy = createdBy == null ? "" : createdBy;
        writerVersion = writerVersion == null ? "" : writerVersion;
        properties = Collections.unmodifiableMap(new LinkedHashMap<>(properties));
        columns = List.copyOf(columns);
    }

    public ColumnMetadata column(String nameOrPath) {
        for (ColumnMetadata column : columns) {
            if (column.name().equals(nameOrPath) || column.path().equals(nameOrPath)) {
                return column;
            }
        }
        return null;
    }
}
