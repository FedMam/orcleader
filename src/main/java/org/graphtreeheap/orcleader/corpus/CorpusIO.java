package org.graphtreeheap.orcleader.corpus;

import org.graphtreeheap.orcleader.table.Table;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;

/** Dispatches corpus files to the right reader based on their extension. */
public final class CorpusIO {

    /** Full sequential pass, at most 1024 rows per decoded batch. */
    public static void scan(Path path, List<String> columns, CsvOptions options, TableConsumer sink)
            throws IOException {
        String name = path.getFileName().toString().toLowerCase(Locale.ROOT);
        if (name.endsWith(".parquet")) ParquetTableReader.scan(path, columns, sink);
        else if (name.endsWith(".orc")) OrcTableReader.scan(path, columns, sink);
        else CsvReader.scanFull(path, options == null ? CsvOptions.forPath(path) : options, columns, sink);
    }

    /** Rejects oversized inputs rather than silently treating a sample as a full table. */
    public static Table readComplete(Path path, CsvOptions options, int maxRows, long maxBytes) throws IOException {
        if (maxRows < 1 || maxBytes < 1) throw new IllegalArgumentException("invalid full-table budget");
        java.util.ArrayList<Table> batches = new java.util.ArrayList<>();
        long[] totals = {0, 0};
        scan(path, List.of(), options, batch -> {
            totals[0] += batch.rowCount();
            for (var column : batch.columns()) totals[1] += column.retainedBytes();
            if (totals[0] > maxRows || totals[1] > maxBytes) {
                throw new IOException("whole-file oracle input exceeds row/payload budget");
            }
            batches.add(batch);
        });
        if (batches.isEmpty() || totals[0] == 0) throw new IOException("whole-file oracle requires a nonempty table");
        java.util.ArrayList<org.graphtreeheap.orcleader.table.Column> columns = new java.util.ArrayList<>();
        for (int c = 0; c < batches.get(0).columns().size(); c++) {
            int index = c;
            columns.add(org.graphtreeheap.orcleader.table.Column.concatenate(
                    batches.stream().map(b -> b.columns().get(index)).toList()));
        }
        Table table = Table.of(columns, totals[0]);
        var metadata = org.graphtreeheap.orcleader.metadata.MetadataReader.read(path, table, List.of());
        var names = table.columns().stream().map(org.graphtreeheap.orcleader.table.Column::name).toList();
        if (metadata.columns().stream().anyMatch(c -> c.repeated() || c.nestingDepth() > 0 || !names.contains(c.path()))) {
            throw new IOException("whole-file oracle refuses unsupported or omitted source fields");
        }
        if (metadata.rowCountExact() && metadata.rowCount() != totals[0]) throw new IOException("incomplete source scan");
        return table;
    }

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
            CsvOptions options = csvOptions != null ? csvOptions : CsvOptions.forPath(path);
            Table table = CsvReader.read(path, options, sample);
            return columns == null || columns.isEmpty() ? table : table.select(columns);
        }
        throw new IOException("unknown corpus format (expected .parquet, .orc, .csv, .tbl or .dat): " + path);
    }
}
