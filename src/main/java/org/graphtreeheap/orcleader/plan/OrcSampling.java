package org.graphtreeheap.orcleader.plan;

import org.graphtreeheap.orcleader.corpus.*;
import org.graphtreeheap.orcleader.table.*;
import java.io.IOException;
import java.nio.file.Path;
import java.util.*;

/** Contiguous strata with equal decoded-payload mass; every source row has exactly one weight. */
final class OrcSampling {
    record Region(long start, long rows) { }
    record Sample(Table table, List<Region> regions) { }
    private record Block(long start, long rows, long bytes) { }
    static Sample read(Path path, long rows, SampleSpec requested, long budget, CsvOptions csv) throws IOException {
        return read(path, rows, requested, budget, csv, 1);
    }
    static Sample read(Path path, long rows, SampleSpec requested, long budget, CsvOptions csv, int alignment) throws IOException {
        if (rows < 1) throw new IOException("planner requires a nonempty source");
        int count = (int) Math.min(rows, requested.maxRows());
        if (rows == count) return new Sample(PlanningSample.read(path, rows, requested, budget, 1, csv), List.of(new Region(0, rows)));
        var blocks = new ArrayList<Block>(); long[] position = {0};
        PlanningSample.scan(path, csv, budget, batch -> {
            long bytes = batch.columns().stream().mapToLong(Column::payloadBytes).sum();
            blocks.add(new Block(position[0], batch.rowCount(), Math.max(1, bytes))); position[0] += batch.rowCount();
            if (blocks.size() >= 4096) {
                var merged = new ArrayList<Block>();
                for (int i = 0; i < blocks.size(); i += 2) {
                    var a = blocks.get(i); var b = blocks.get(i + 1);
                    merged.add(new Block(a.start(), a.rows() + b.rows(), Math.addExact(a.bytes(), b.bytes())));
                }
                blocks.clear(); blocks.addAll(merged);
            }
        });
        if (position[0] != rows) throw new IOException("source row count changed while stratifying");
        int windows = Math.min(Math.min(Math.max(1, (int) ((count - rows % alignment) / alignment)), requested.windows()), blocks.size());
        var regions = new ArrayList<Region>();
        double total = blocks.stream().mapToDouble(Block::bytes).sum(), seen = 0; long start = 0;
        for (var block : blocks) {
            seen += block.bytes();
            if (regions.size() < windows - 1 && seen >= total * (regions.size() + 1) / windows) {
                long end = (block.start() + block.rows()) / alignment * alignment;
                if (end > start && end < rows) { regions.add(new Region(start, end - start)); start = end; }
            }
        }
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
            long from = w == regions.size() - 1 ? region.start() + region.rows() - take : region.start();
            intervals.add(new SampleWindow(destination, take, from, -1, w, "orc-payload-stratum")); destination += take;
        }
        return new Sample(PlanningSample.readIntervals(path, rows, intervals, budget, csv, true), List.copyOf(regions));
    }
}
