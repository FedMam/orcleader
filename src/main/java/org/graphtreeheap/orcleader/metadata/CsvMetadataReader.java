package org.graphtreeheap.orcleader.metadata;

import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.Table;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Builds metadata for a text file from the sampled table, since text has no footer. */
final class CsvMetadataReader {

    private CsvMetadataReader() {
    }

    static FileMetadata fromSample(Path path, Table table, List<String> selectedColumns) throws IOException {
        Set<String> wanted = selectedColumns == null || selectedColumns.isEmpty()
                ? null : new LinkedHashSet<>(selectedColumns);
        List<ColumnMetadata> columns = new ArrayList<>();
        for (Column column : table.columns()) {
            if (wanted != null && !wanted.contains(column.name())) {
                continue;
            }
            columns.add(new ColumnMetadata(
                    column.name(),
                    column.name(),
                    column.type().kind().name(),
                    column.type().toString(),
                    column.hasNulls(),
                    false,
                    0,
                    column.hasNulls() ? 1 : 0,
                    0,
                    column.size(),
                    -1,
                    -1,
                    "",
                    "NONE",
                    false,
                    null,
                    null,
                    (long) column.nullCount(),
                    null));
        }
        long sourceRows = table.sourceRowCount();
        return new FileMetadata(
                path,
                "CSV",
                Files.size(path),
                sourceRows > 0 ? sourceRows : table.rowCount(),
                sourceRows > 0,
                0,
                "NONE",
                "",
                "",
                Map.of(),
                columns);
    }
}
