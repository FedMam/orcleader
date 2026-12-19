package org.graphtreeheap.orcleader.plan;

import org.graphtreeheap.orcleader.corpus.CorpusIO;
import org.graphtreeheap.orcleader.corpus.CsvOptions;
import org.graphtreeheap.orcleader.corpus.SampleSpec;
import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.SampleWindow;
import org.graphtreeheap.orcleader.table.Table;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** Retains bounded row intervals from the existing batch decoder, across physical group boundaries. */
final class PlanningSample {
    private PlanningSample() { }

    static Table read(Path path, long rows, SampleSpec requested, long maxBytes, int alignment,
                      CsvOptions csv) throws IOException {
        if (rows < 1) throw new IOException("planner requires a nonempty source");
        int count = (int) Math.min(rows, requested.maxRows());
        if (64L + 16L * count > maxBytes) throw new IOException("planner sample exceeds payload budget");
        int windows = Math.min(count, requested.windows());
        var effective = new SampleSpec(count, windows);
        List<SampleWindow> intervals = new ArrayList<>();
        long previousEnd = 0;
        int destination = 0;
        for (int w = 0; w < windows; w++) {
            int quota = effective.rowsPerWindow(w, windows);
            long spread = rows / windows * w + rows % windows * w / windows;
            long start = count == rows ? previousEnd : Math.max(previousEnd, spread / alignment * alignment);
            int take = (int) Math.min(quota, rows - start);
            intervals.add(new SampleWindow(destination, take, start, -1, -1, "source-row-interval"));
            previousEnd = start + take;
            destination += take;
        }
        return readIntervals(path, rows, intervals, maxBytes, csv, false);
    }

    static Table readIntervals(Path path, long rows, List<SampleWindow> intervals, long maxBytes, CsvOptions csv, boolean bounded) throws IOException {
        List<Table> pieces = new ArrayList<>();
        long[] sourcePosition = {0}, payload = {0};
        int[] interval = {0};
        org.graphtreeheap.orcleader.corpus.TableConsumer sink = batch -> {
            long batchStart = sourcePosition[0], batchEnd = batchStart + batch.rowCount();
            sourcePosition[0] = batchEnd;
            while (interval[0] < intervals.size()) {
                var window = intervals.get(interval[0]);
                long end = window.sourceRowStart() + window.rows();
                if (window.sourceRowStart() >= batchEnd) break;
                int from = (int) Math.max(0, window.sourceRowStart() - batchStart);
                int to = (int) Math.min(batch.rowCount(), end - batchStart);
                if (to > from) {
                    var piece = PlanningInput.slice(batch, from, to - from);
                    long added = pieces.isEmpty() ? 64L * piece.columns().size() : 0;
                    for (var column : piece.columns()) added = Math.addExact(added, column.payloadBytes());
                    if (added > maxBytes - payload[0]) throw new IOException("planner sample exceeds payload budget");
                    payload[0] += added;
                    pieces.add(piece);
                }
                if (end > batchEnd) break;
                interval[0]++;
            }
        };
        if (bounded) scan(path, csv, maxBytes, sink); else CorpusIO.scan(path, List.of(), csv, sink);
        if (sourcePosition[0] != rows || interval[0] != intervals.size() || pieces.isEmpty()) {
            throw new IOException("source row count changed while sampling");
        }
        List<Column> columns = new ArrayList<>();
        for (int c = 0; c < pieces.get(0).columns().size(); c++) {
            int column = c;
            columns.add(Column.concatenate(pieces.stream().map(p -> p.columns().get(column)).toList()));
        }
        return Table.of(columns, rows, intervals.stream().map(SampleWindow::sampleStart).toList()).withSampleWindows(intervals);
    }
    static void scan(Path path, CsvOptions csv, long budget, org.graphtreeheap.orcleader.corpus.TableConsumer sink) throws IOException {
        String name = path.getFileName().toString().toLowerCase(java.util.Locale.ROOT);
        long batch = Math.min(4L << 20, budget);
        if (name.endsWith(".parquet")) org.graphtreeheap.orcleader.corpus.ParquetTableReader.scan(path, List.of(), 128L << 20, batch, sink);
        else if (name.endsWith(".orc")) org.graphtreeheap.orcleader.corpus.OrcTableReader.scan(path, List.of(), batch, sink);
        else CorpusIO.scan(path, List.of(), csv, sink);
    }

}
