package org.graphtreeheap.orcleader.corpus;

import org.graphtreeheap.orcleader.table.Table;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;

/** Dispatches corpus files to the right reader based on their extension. */
public final class CorpusIO {

    private CorpusIO() {
    }

    public static Table read(Path path, SampleSpec sample, List<String> columns) throws IOException {
        return read(path, sample, columns, null);
    }

    /**
     * @param csvOptions overrides the delimiter/header defaults inferred from
     *                   the extension; {@code null} means infer
     */
    public static Table read(Path path, SampleSpec sample, List<String> columns,
                             CsvOptions csvOptions) throws IOException {
        String name = path.getFileName().toString().toLowerCase(Locale.ROOT);
        if (name.endsWith(".parquet")) {
            return ParquetTableReader.read(path, sample, columns);
        }
        if (name.endsWith(".orc")) {
            return OrcTableReader.read(path, sample, columns);
        }
        if (name.endsWith(".csv") || name.endsWith(".tbl") || name.endsWith(".dat")
                || name.endsWith(".tsv") || name.endsWith(".txt")) {
            CsvOptions options = csvOptions != null ? csvOptions
                    : (name.endsWith(".tbl") || name.endsWith(".dat") ? CsvOptions.tpc() : CsvOptions.csv());
            Table table = CsvReader.read(path, options, sample);
            return columns == null || columns.isEmpty() ? table : table.select(columns);
        }
        throw new IOException("unknown corpus format (expected .parquet, .orc, .csv, .tbl or .dat): " + path);
    }
}
