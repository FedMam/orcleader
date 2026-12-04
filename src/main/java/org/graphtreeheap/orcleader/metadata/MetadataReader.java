package org.graphtreeheap.orcleader.metadata;

import org.graphtreeheap.orcleader.table.Table;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;

/**
 * Format dispatch for footer metadata.
 *
 * <p>Parquet and ORC are read from their real footers. CSV/TSV/TPC text has no
 * footer, so its schema is inferred from the sampled table.
 */
public final class MetadataReader {

    private MetadataReader() {
    }

    public static FileMetadata read(Path path, Table sample, List<String> selectedColumns)
            throws IOException {
        String name = path.getFileName().toString().toLowerCase(Locale.ROOT);
        if (name.endsWith(".parquet")) {
            return ParquetMetadataReader.read(path, selectedColumns);
        }
        if (name.endsWith(".orc")) {
            return OrcMetadataReader.read(path, selectedColumns);
        }
        return CsvMetadataReader.fromSample(path, sample, selectedColumns);
    }
}
