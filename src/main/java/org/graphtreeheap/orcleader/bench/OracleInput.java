package org.graphtreeheap.orcleader.bench;

import org.graphtreeheap.orcleader.corpus.CorpusIO;
import org.graphtreeheap.orcleader.corpus.CsvOptions;
import org.graphtreeheap.orcleader.corpus.FlatSourceSchema;
import org.graphtreeheap.orcleader.corpus.ScanLimits;
import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.Table;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** Schema admission and bounded materialization for the small-table oracle. */
public final class OracleInput {
    private OracleInput() { }

    public static Table read(Path path, CsvOptions options, int maxRows, long maxBytes) throws IOException {
        ScanLimits limits = new ScanLimits(maxRows, maxBytes);
        var source = FlatSourceSchema.inspect(path);
        if (source.rows() > maxRows) throw new IOException("whole-file oracle input exceeds row budget");
        List<Table> batches = new ArrayList<>();
        CorpusIO.scan(path, List.of(), options, limits, batches::add);
        int rows = batches.stream().mapToInt(Table::rowCount).sum();
        if (rows == 0) throw new IOException("whole-file oracle requires a nonempty table");
        List<Column> columns = new ArrayList<>();
        for (int c = 0; c < batches.get(0).columns().size(); c++) {
            int index = c;
            columns.add(Column.concatenate(batches.stream().map(b -> b.columns().get(index)).toList()));
        }
        if (source.rows() >= 0 && source.rows() != rows) throw new IOException("incomplete source scan");
        if (!source.fields().isEmpty() && !source.fields().equals(columns.stream().map(Column::name).toList())) {
            throw new IOException("whole-file oracle refuses omitted or reordered source fields");
        }
        return Table.of(columns, rows);
    }

}
