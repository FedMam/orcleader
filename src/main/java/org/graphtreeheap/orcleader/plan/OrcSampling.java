package org.graphtreeheap.orcleader.plan;

import org.graphtreeheap.orcleader.corpus.*;
import org.graphtreeheap.orcleader.table.*;
import java.io.IOException;
import java.nio.file.Path;
import java.util.*;

/** Contiguous strata with equal decoded-payload mass; every source row has exactly one weight. */
final class OrcSampling {
    record Region(long start, long rows) { }
    record Sample(Table table, List<Region> regions, long maxRowBytes) { }
    private record Block(long start, long rows, long bytes, double nullFraction, double repetition) { }
    static Sample read(Path path, long rows, SampleSpec requested, long budget, CsvOptions csv) throws IOException {
        return read(path, rows, requested, budget, csv, 1);
    }
    static Sample read(Path path, long rows, SampleSpec requested, long budget, CsvOptions csv, int alignment) throws IOException {
        return read(path, rows, requested, budget, csv, alignment, 0);
    }
    static Sample read(Path path, long rows, SampleSpec requested, long budget, CsvOptions csv, int alignment, long seed) throws IOException {
        if (rows < 1) throw new IOException("planner requires a nonempty source");
        int count = (int) Math.min(rows, requested.maxRows());
        if (rows == count) {
            var complete = PlanningSample.read(path, rows, new SampleSpec(count, 1), budget, 1, csv);
            if (complete.rowCount() == rows) return new Sample(complete, List.of(new Region(0, rows)), maxRowBytes(complete));
            count = complete.rowCount();
        }
        var blocks = new ArrayList<Block>(); long[] position = {0}, maxRow = {0};
        PlanningSample.scan(path, csv, budget, batch -> {
            maxRow[0] = Math.max(maxRow[0], maxRowBytes(batch));
            long bytes = batch.columns().stream().mapToLong(Column::payloadBytes).sum();
            double nulls = 0, repetition = 0;
            for (var column : batch.columns()) {
                nulls += column.nullCount() / (double) batch.rowCount();
                int countValues = Math.min(32, column.size());
                var unique = new HashSet<Object>();
                for (int i = 0; i < countValues; i++) {
                    int row = countValues == 1 ? 0 : (int) ((long) i * (column.size() - 1) / (countValues - 1));
                    Object value = column.value(row);
                    unique.add(value instanceof byte[] data ? java.nio.ByteBuffer.wrap(data) : value);
                }
                repetition += 1 - unique.size() / (double) countValues;
            }
            blocks.add(new Block(position[0], batch.rowCount(), Math.max(1, bytes), nulls / batch.columns().size(), repetition / batch.columns().size())); position[0] += batch.rowCount();
            if (blocks.size() >= 4096) {
                var merged = new ArrayList<Block>();
                for (int i = 0; i < blocks.size(); i += 2) {
                    var a = blocks.get(i); var b = blocks.get(i + 1);
                    long combined = a.rows() + b.rows();
                    merged.add(new Block(a.start(), combined, Math.addExact(a.bytes(), b.bytes()),
                            (a.nullFraction() * a.rows() + b.nullFraction() * b.rows()) / combined,
                            (a.repetition() * a.rows() + b.repetition() * b.rows()) / combined));
                }
                blocks.clear(); blocks.addAll(merged);
            }
        });
        if (position[0] != rows) throw new IOException("source row count changed while stratifying");
        int windows = Math.min(Math.min(Math.max(1, (int) ((count - rows % alignment) / alignment)), requested.windows()), blocks.size());
        var cuts = new TreeSet<Long>();
        var changes = new ArrayList<Integer>();
        for (int i = 1; i < blocks.size(); i++) if (change(blocks.get(i - 1), blocks.get(i)) >= 1) changes.add(i);
        changes.sort(Comparator.comparingDouble((Integer i) -> change(blocks.get(i - 1), blocks.get(i))).reversed());
        for (int i : changes) {
            long cut = blocks.get(i).start() / alignment * alignment;
            if (cut > 0 && cut < rows && cuts.size() < windows / 2 && cuts.size() < windows - 1) cuts.add(cut);
        }
        double total = blocks.stream().mapToDouble(Block::bytes).sum(), seen = 0;
        int quantile = 1;
        for (var block : blocks) {
            seen += block.bytes();
            while (quantile < windows && seen >= total * quantile / windows) {
                long cut = (block.start() + block.rows()) / alignment * alignment;
                if (cut > 0 && cut < rows && cuts.size() < windows - 1) cuts.add(cut);
                quantile++;
            }
        }
        var regions = new ArrayList<Region>(); long start = 0;
        for (long end : cuts) { regions.add(new Region(start, end - start)); start = end; }
        regions.add(new Region(start, rows - start));
        int[] allocation = new int[regions.size()]; int remaining = count;
        if (alignment > 1) {
            for (int r = 0; r < regions.size(); r++) {
                long tail = r == regions.size() - 1 ? rows % alignment : 0;
                allocation[r] = (int) Math.min(regions.get(r).rows(), alignment + tail); remaining -= allocation[r];
            }
            if (remaining < 0) throw new IOException("aligned output groups and source tail exceed sample row budget");
        }
        while (remaining > 0) {
            int eligible = 0;
            for (int r = 0; r < regions.size(); r++) if (allocation[r] < regions.get(r).rows()) eligible++;
            if (eligible == 0) break;
            int quota = Math.max(1, remaining / eligible);
            for (int r = 0; r < regions.size() && remaining > 0; r++) {
                int added = (int) Math.min(Math.min(quota, remaining), regions.get(r).rows() - allocation[r]);
                allocation[r] += added; remaining -= added;
            }
        }
        var intervals = new ArrayList<SampleWindow>(); int destination = 0;
        for (int w = 0; w < regions.size(); w++) {
            var region = regions.get(w); int take = allocation[w];
            if (alignment > 1) {
                long tail = w == regions.size() - 1 ? rows % alignment : 0;
                take = (int) (Math.max(0, take - tail) / alignment * alignment + Math.min(take, tail));
                if (take == 0) throw new IOException("no aligned output row group fits stratified sample");
            }
            long slots = (region.rows() - take) / alignment;
            long from = w == regions.size() - 1 ? region.start() + region.rows() - take
                    : region.start() + new SplittableRandom(0x6f72636cL + w * 31L + seed * 1009L).nextLong(slots + 1) * alignment;
            intervals.add(new SampleWindow(destination, take, from, -1, w, "orc-payload-stratum")); destination += take;
        }
        return new Sample(PlanningSample.readAdaptive(path, rows, intervals, budget, csv, alignment), List.copyOf(regions), maxRow[0]);
    }

    private static long maxRowBytes(Table table) {
        long maximum = 1;
        for (int row = 0; row < table.rowCount(); row++) {
            long bytes = 0;
            for (var column : table.columns()) bytes = Math.addExact(bytes, column.rowPayloadBytes(row));
            maximum = Math.max(maximum, bytes);
        }
        return maximum;
    }

    private static double change(Block a, Block b) {
        double ratio = Math.abs(Math.log((double) a.bytes() / a.rows() / ((double) b.bytes() / b.rows()))) / Math.log(2);
        return Math.max(ratio, Math.max(Math.abs(a.nullFraction() - b.nullFraction()), Math.abs(a.repetition() - b.repetition())) * 4);
    }
}
