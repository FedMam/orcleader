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
        return read(path, rows, requested, maxBytes, alignment, alignment, csv);
    }
    static Table read(Path path, long rows, SampleSpec requested, long maxBytes, int alignment, int minimumAlignment,
                      CsvOptions csv) throws IOException {
        if (rows < 1) throw new IOException("planner requires a nonempty source");
        int count = (int) Math.min(rows, requested.maxRows());
        int windows = Math.min(Math.min(count, requested.windows()), (int) Math.min(4096, Math.max(1, maxBytes / 64)));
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
        return readAdaptive(path, rows, intervals, maxBytes, csv, minimumAlignment);
    }

    private static final class SampleBudgetException extends IOException {
        SampleBudgetException() { super("planner sample exceeds payload budget"); }
    }

    static Table readAdaptive(Path path, long rows, List<SampleWindow> requested, long maxBytes,
                              CsvOptions csv, int alignment) throws IOException {
        var intervals = requested;
        while (true) {
            try { return readIntervals(path, rows, intervals, maxBytes, csv, true); }
            catch (SampleBudgetException overflow) {
                long[] costs = intervalCosts(path, intervals, maxBytes, csv);
                long total = 0;
                for (long cost : costs) total = Math.addExact(total, cost);
                // Leave room for column headers and local variation after moving a tail window.
                double scale = Math.min(.9, .9 * maxBytes / Math.max(1, total));
                var smaller = new ArrayList<SampleWindow>();
                int destination = 0;
                boolean reduced = false;
                for (var window : intervals) {
                    int tail = window.sourceRowStart() + window.rows() == rows ? (int) (rows % alignment) : 0;
                    int count = (int) ((window.rows() - tail) * scale) / alignment * alignment + tail;
                    if (count < Math.min(alignment, window.rows())) throw overflow;
                    reduced |= count < window.rows();
                    long from = tail > 0 || window.sourceRowStart() + window.rows() == rows
                            ? rows - count : window.sourceRowStart();
                    smaller.add(new SampleWindow(destination, count, from, -1, window.sourceUnit(), "byte-budget-" + window.kind()));
                    destination += count;
                }
                if (!reduced) throw overflow;
                intervals = List.copyOf(smaller);
            }
        }
    }

    private static long[] intervalCosts(Path path, List<SampleWindow> intervals, long budget, CsvOptions csv) throws IOException {
        long[] costs = new long[intervals.size()], position = {0};
        int[] next = {0};
        scan(path, csv, budget, batch -> {
            long start = position[0], end = start + batch.rowCount(); position[0] = end;
            for (int i = next[0]; i < intervals.size(); i++) {
                var window = intervals.get(i);
                if (window.sourceRowStart() >= end) break;
                long stop = window.sourceRowStart() + window.rows();
                int from = (int) Math.max(0, window.sourceRowStart() - start), to = (int) Math.min(batch.rowCount(), stop - start);
                if (to > from) for (var column : batch.columns()) {
                    costs[i] = Math.addExact(costs[i], column.slice(from, to).payloadBytes());
                }
                if (stop <= end) next[0] = i + 1;
            }
        });
        return costs;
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
                    if (added > maxBytes - payload[0]) throw new SampleBudgetException();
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
