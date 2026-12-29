package org.graphtreeheap.orcleader.plan;

import org.graphtreeheap.orcleader.table.SampleWindow;
import org.graphtreeheap.orcleader.corpus.*;
import org.graphtreeheap.orcleader.profile.FullScanProfiler;
import org.graphtreeheap.orcleader.runtime.RunMetadata;
import org.graphtreeheap.orcleader.table.Table;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

record PlanningInput(Table sample, ParquetPlan.Source source, ParquetPlan.Sampling sampling,
                     List<ParquetPlan.Cardinality> fullScan, List<OrcSampling.Region> strata, long maxRowBytes) {
    PlanningInput(Table sample, ParquetPlan.Source source, ParquetPlan.Sampling sampling, List<ParquetPlan.Cardinality> fullScan, List<OrcSampling.Region> strata) {
        this(sample, source, sampling, fullScan, strata, 0);
    }
    PlanningInput(Table sample, ParquetPlan.Source source, ParquetPlan.Sampling sampling, List<ParquetPlan.Cardinality> fullScan) {
        this(sample, source, sampling, fullScan, List.of());
    }
    static PlanningInput read(Path path, PlannerConfig config) throws IOException { return read(path, config, false); }
    static PlanningInput read(Path path, PlannerConfig config, boolean orc) throws IOException {
        var identity = RunMetadata.source(path);
        var schema = FlatSourceSchema.inspect(path);
        org.graphtreeheap.orcleader.convert.InputAdmission.check(path,
                org.graphtreeheap.orcleader.convert.ConversionOptions.defaults().maxDecodeGroupBytes());
        boolean csv = schema.rows() < 0;
        CsvOptions options = csv ? config.csvOptions() == null ? CsvOptions.forPath(path) : config.csvOptions() : null;
        List<ParquetPlan.Cardinality> cardinality = new ArrayList<>();
        long rows = schema.rows();
        if (config.fullScan()) {
            var full = FullScanProfiler.scan(path, List.of(), options, 100000, 16L * 1024 * 1024);
            rows = ((Number) full.get("rows")).longValue();
            for (var entry : ((Map<?, ?>) full.get("columns")).entrySet()) {
                var c = (Map<?, ?>) entry.getValue();
                cardinality.add(new ParquetPlan.Cardinality(entry.getKey().toString(), number(c, "rows"), number(c, "nulls"),
                        number(c, "distinct"), Boolean.TRUE.equals(c.get("distinctExact")), "full-source"));
            }
        } else if (csv) {
            long[] count = {0};
            CorpusIO.scan(path, List.of(), options, batch -> count[0] += batch.rowCount());
            rows = count[0];
        }
        if (64L * schema.fields().size() > config.maxSampleBytes()) throw new IOException("planner sample exceeds payload budget");
        int alignment = config.layouts().stream().mapToInt(ParquetLayout::rowGroupRows).max().orElseThrow();
        int minimumAlignment = config.layouts().stream().mapToInt(ParquetLayout::rowGroupRows).min().orElseThrow();
        long sampleBudget = rows > config.sample().maxRows() ? config.maxSampleBytes() - config.maxSampleBytes() / 4 : config.maxSampleBytes();
        int probeWindows = config.sample().windows();
        OrcSampling.Sample stratified = orc ? OrcSampling.read(path, rows,
                new SampleSpec(config.sample().maxRows(), probeWindows), sampleBudget, options) : null;
        Table sample = orc ? stratified.table() : PlanningSample.read(path, rows, config.sample(), sampleBudget, alignment, minimumAlignment, options);
        if (!schema.fields().isEmpty() && !schema.fields().equals(sample.columns().stream().map(c -> c.name()).toList())) {
            throw new IOException("planner refuses omitted or reordered source fields");
        }
        if (rows < 1 || sample.rowCount() < 1) throw new IOException("planner requires a nonempty source");
        if (!identity.equals(RunMetadata.source(path))) throw new IOException("source changed while sampling");
        boolean complete = rows == sample.rowCount();
        if (complete) {
            long expected = 0;
            for (var window : sample.sampleWindows()) {
                if (window.sourceRowStart() != expected) { complete = false; break; }
                expected += window.rows();
            }
        }
        return new PlanningInput(sample, new ParquetPlan.Source(path.toRealPath().toString(), identity.get("sha256").toString(),
                ((Number) identity.get("bytes")).longValue(), rows, schema.rawSchema(), options),
                new ParquetPlan.Sampling(config.sample().maxRows(), orc ? probeWindows : config.sample().windows(), sample.rowCount(), complete,
                        sample.sampleWindows()), List.copyOf(cardinality), stratified == null ? List.of() : stratified.regions(), stratified == null ? 0 : stratified.maxRowBytes());
    }

    private static long number(Map<?, ?> map, String key) { return ((Number) map.get(key)).longValue(); }

    record Probes(List<Table> groups, Table tail, boolean tailObserved, List<String> warnings) { }

    Probes probes(ParquetLayout layout, int cap) throws IOException {
        int groupRows = layout.rowGroupRows();
        List<Table> candidates = new ArrayList<>();
        List<String> warnings = new ArrayList<>();
        List<SampleWindow> regions = regions();
        for (var window : regions) {
            long sourceStart = window.sourceRowStart();
            int skip = sourceStart < 0 ? 0 : (int) ((groupRows - sourceStart % groupRows) % groupRows);
            for (int offset = skip; offset + groupRows <= window.rows(); offset += groupRows) {
                candidates.add(slice(sample, window.sampleStart() + offset, groupRows));
            }
            if (sourceStart < 0) warnings.add("unknown-output-row-group-alignment");
        }
        long full = source.rows() / groupRows;
        if (full > 0 && candidates.isEmpty()) throw new IOException("no complete contiguous output row group; increase --sample-rows or reduce --windows");
        List<Table> groups = new ArrayList<>();
        int count = sampling.completeInput() ? candidates.size() : Math.min(cap, candidates.size());
        for (int i = 0; i < count; i++) {
            int index = count <= 1 ? 0 : (int) ((long) i * (candidates.size() - 1) / (count - 1));
            groups.add(candidates.get(index));
        }
        int tailRows = (int) (source.rows() % groupRows);
        Table tail = null;
        boolean observed = tailRows == 0;
        if (tailRows > 0) {
            for (var window : regions) {
                if (window.rows() >= tailRows && window.sourceRowStart() >= 0
                        && window.sourceRowStart() + window.rows() == source.rows()) {
                    tail = slice(sample, window.sampleStart() + window.rows() - tailRows, tailRows);
                    observed = true;
                    break;
                }
            }
            if (tail == null) for (var window : regions) {
                if (window.rows() >= tailRows) { tail = slice(sample, window.sampleStart(), tailRows); break; }
            }
            if (tail == null) throw new IOException("sample has no contiguous tail-sized fragment; increase --sample-rows");
        }
        if (!observed) warnings.add("source-tail-not-observed");
        if (!sampling.completeInput()) warnings.add("extrapolation-from-sampled-row-groups; no calibrated uncertainty interval");
        if (!sampling.completeInput() && sample.sampleWindows().size() == 1) warnings.add("only-one-source-region-observed");
        return new Probes(List.copyOf(groups), tail, observed, warnings.stream().distinct().toList());
    }

    private List<SampleWindow> regions() {
        if (sampling.completeInput()) return List.of(new SampleWindow(
                0, sample.rowCount(), 0, -1, -1, "complete-source"));
        List<SampleWindow> regions = new ArrayList<>();
        for (var window : sample.sampleWindows()) {
            if (!regions.isEmpty()) {
                var previous = regions.get(regions.size() - 1);
                if (previous.sourceRowStart() >= 0 && window.sourceRowStart() == previous.sourceRowStart() + previous.rows()
                        && previous.sampleStart() + previous.rows() == window.sampleStart()) {
                    regions.set(regions.size() - 1, new SampleWindow(previous.sampleStart(),
                            previous.rows() + window.rows(), previous.sourceRowStart(), -1, -1, "contiguous-source-rows"));
                    continue;
                }
            }
            regions.add(window);
        }
        return regions;
    }

    Table validationTable() {
        return sampling.completeInput() ? Table.of(sample.columns(), source.rows()) : sample.window(0);
    }

    static Table slice(Table table, int start, int count) {
        return Table.of(table.columns().stream().map(c -> c.slice(start, start + count)).toList());
    }
}
