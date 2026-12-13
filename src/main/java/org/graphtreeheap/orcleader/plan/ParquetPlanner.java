package org.graphtreeheap.orcleader.plan;

import org.apache.parquet.column.Encoding;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.runtime.RunMetadata;
import org.graphtreeheap.orcleader.table.Table;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

/** Greedy column search under each fixed layout, followed by verified multi-column writes. */
public final class ParquetPlanner {
    private static final ParquetCandidate BASELINE = new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1);
    private final PlannerConfig config;
    public ParquetPlanner(PlannerConfig config) { this.config = config; }

    public ParquetPlan run(Path input, Path oracle) throws IOException {
        PlanningInput data = PlanningInput.read(input, config);
        Files.createDirectories(config.tempDir());
        Path directory = Files.createTempDirectory(config.tempDir(), "plan-");
        try {
            Session session = new Session(data, directory);
            List<ParquetPlan.LayoutResult> results = new ArrayList<>();
            // Prepare baselines for every layout before spending the alternative budget.
            List<Baseline> baselines = new ArrayList<>();
            for (ParquetLayout layout : config.layouts()) {
                try { baselines.add(session.baseline(layout)); }
                catch (IOException | RuntimeException | LinkageError e) {
                    baselines.add(null);
                    results.add(new ParquetPlan.LayoutResult(layout.id(), layout, "unavailable", e.toString(),
                            List.of(), null, null, null, null, List.of()));
                }
            }
            for (Baseline baseline : baselines) if (baseline != null) results.add(session.search(baseline));
            var good = results.stream().filter(r -> "ok".equals(r.status())).toList();
            if (good.isEmpty()) throw new IOException("no usable Parquet layout: " + results.stream().map(ParquetPlan.LayoutResult::reason).toList());
            var selected = good.stream().min(Comparator.comparingLong(r -> data.sampling().completeInput()
                    ? r.validation().actualBytes() : r.predicted().totalBytes())).orElseThrow();
            long declared = 0;
            for (var field : data.sample().columns()) declared += (long) MatrixRunner.parquetEncodings(field.type()).size()
                    * config.codecs().size() * config.layouts().size();
            boolean complete = session.evaluated == declared && session.failures == 0 && good.size() == config.layouts().size();
            List<String> stops = new ArrayList<>();
            if (!complete) stops.add(session.budgetReached() ? "alternative-search-budget" : "unavailable-candidate-or-layout");
            var search = new ParquetPlan.Search(config.maxAlternativeEvaluations(), session.attempted, declared,
                    session.evaluated, complete, false, session.elapsedMillis(), session.writes, stops);
            var plan = new ParquetPlan(ParquetPlan.VERSION, ParquetPlan.MODEL, data.source(),
                    data.sample().columns().stream().map(c -> new ParquetPlan.Field(c.name(), ParquetPlan.ValueType.of(c.type()))).toList(),
                    versions(), new ParquetPlan.Settings(config.maxSampleBytes(), config.maxGroupProbes(), config.maxMillis(),
                            config.fullScan(), config.codecs()), data.sampling(), data.fullScan(), search, List.copyOf(results), selected.id(),
                    new ParquetPlan.Comparison("not-supplied", null, null, null, null, false));
            if (oracle != null) {
                var comparison = OracleComparison.compare(plan, oracle);
                plan = new ParquetPlan(plan.schemaVersion(), plan.modelVersion(), plan.source(), plan.schema(), plan.versions(), plan.settings(),
                        plan.sampling(), plan.fullScan(), plan.search(), plan.layouts(), plan.selectedLayoutId(), comparison);
            }
            if (!data.source().sha256().equals(RunMetadata.source(input).get("sha256"))) throw new IOException("source changed while planning");
            return plan;
        } finally {
            try (var files = Files.walk(directory)) {
                for (Path path : files.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
            }
        }
    }

    private record Baseline(ParquetLayout layout, PlanningInput.Probes probes, FileMetaData footer,
                            List<RowGroupModel.Column> columns) { }

    private final class Session {
        private final PlanningInput input;
        private final Path file;
        private final long started = System.nanoTime();
        private int attempted, failures;
        private long evaluated, writes;
        Session(PlanningInput input, Path directory) { this.input = input; file = directory.resolve("probe.parquet"); }
        long elapsedMillis() { return (System.nanoTime() - started) / 1_000_000; }
        boolean budgetReached() { return attempted >= config.maxAlternativeEvaluations() || elapsedMillis() >= config.maxMillis(); }

        ParquetProbe write(Table table, List<ParquetCandidate> choices, ParquetLayout layout) throws IOException {
            writes++;
            return ParquetProbe.write(file, table, choices, layout.writerLayout(), config.maxSampleBytes());
        }

        Baseline baseline(ParquetLayout layout) throws IOException {
            var probes = input.probes(layout, config.maxGroupProbes());
            int width = input.sample().columns().size();
            List<List<ParquetProbe.Chunk>> groups = new ArrayList<>();
            for (int i = 0; i < width; i++) groups.add(new ArrayList<>());
            FileMetaData footer = null;
            for (Table group : probes.groups()) {
                var measured = write(group, Collections.nCopies(width, BASELINE), layout);
                footer = measured.footer();
                for (int i = 0; i < width; i++) groups.get(i).add(measured.chunks().get(i));
            }
            ParquetProbe tail = probes.tail() == null ? null : write(probes.tail(), Collections.nCopies(width, BASELINE), layout);
            if (tail != null) footer = tail.footer();
            List<RowGroupModel.Column> columns = new ArrayList<>();
            for (int i = 0; i < width; i++) columns.add(new RowGroupModel.Column(groups.get(i), tail == null ? null : tail.chunks().get(i)));
            evaluated += width;
            return new Baseline(layout, probes, footer, List.copyOf(columns));
        }

        RowGroupModel.Column measureColumn(Baseline baseline, String name, ParquetCandidate choice) throws IOException {
            List<ParquetProbe.Chunk> groups = new ArrayList<>();
            for (Table group : baseline.probes().groups()) {
                groups.add(write(group.select(List.of(name)), List.of(choice), baseline.layout()).chunks().get(0));
            }
            var tail = baseline.probes().tail();
            var partial = tail == null ? null : write(tail.select(List.of(name)), List.of(choice), baseline.layout()).chunks().get(0);
            return new RowGroupModel.Column(groups, partial);
        }

        ParquetPlan.LayoutResult search(Baseline baseline) throws IOException {
            var layout = baseline.layout();
            List<RowGroupModel.Column> models = new ArrayList<>(baseline.columns());
            List<ParquetCandidate> selected = new ArrayList<>(Collections.nCopies(models.size(), BASELINE));
            List<ParquetPlan.ColumnPlan> columns = new ArrayList<>();
            List<String> warnings = new ArrayList<>(baseline.probes().warnings());
            var baseEstimate = RowGroupModel.estimate(baseline.footer(), models, input.source().rows(), layout);
            long currentFileBytes = baseEstimate.totalBytes();
            for (int c = 0; c < models.size(); c++) {
                String name = input.sample().columns().get(c).name();
                List<ParquetPlan.Alternative> alternatives = new ArrayList<>();
                long best = currentFileBytes;
                var initial = models.get(c);
                alternatives.add(new ParquetPlan.Alternative(BASELINE, "ok", "fixed baseline", initial.estimate(input.source().rows(), layout, false), best));
                RowGroupModel.Column bestModel = initial;
                ParquetCandidate bestChoice = BASELINE;
                for (Encoding encoding : MatrixRunner.parquetEncodings(input.sample().columns().get(c).type())) {
                    for (CodecSpec codec : config.codecs()) {
                        var candidate = new ParquetCandidate(encoding, codec.codec(), codec.level());
                        if (candidate.equals(BASELINE)) continue;
                        if (budgetReached()) {
                            alternatives.add(new ParquetPlan.Alternative(candidate, "not-evaluated", "alternative-search-budget", null, null));
                            continue;
                        }
                        attempted++; evaluated++;
                        try {
                            var model = measureColumn(baseline, name, candidate);
                            models.set(c, model);
                            long bytes = RowGroupModel.estimate(baseline.footer(), models, input.source().rows(), layout).totalBytes();
                            alternatives.add(new ParquetPlan.Alternative(candidate, "ok", "", model.estimate(input.source().rows(), layout,
                                    encoding == Encoding.RLE_DICTIONARY), bytes));
                            if (bytes < best) { best = bytes; bestModel = model; bestChoice = candidate; }
                        } catch (IOException | RuntimeException | LinkageError e) {
                            failures++;
                            alternatives.add(new ParquetPlan.Alternative(candidate, "unavailable-or-failed", e.toString(), null, null));
                        } finally { models.set(c, bestModel); }
                    }
                }
                selected.set(c, bestChoice);
                currentFileBytes = best;
                var evidence = bestModel.estimate(input.source().rows(), layout, bestChoice.encoding() == Encoding.RLE_DICTIONARY);
                if (evidence.dispersion() > 0.25) warnings.add("heterogeneous-row-group-sizes:" + name);
                if (bestChoice.encoding() == Encoding.RLE_DICTIONARY && !input.sampling().completeInput()) warnings.add("dictionary-evidence-limited-to-sampled-groups:" + name);
                if (evidence.dictionaryFallback()) warnings.add("dictionary-plain-fallback-observed:" + name);
                columns.add(new ParquetPlan.ColumnPlan(name, bestChoice, List.copyOf(alternatives)));
            }
            var predicted = RowGroupModel.estimate(baseline.footer(), models, input.source().rows(), layout);
            var checked = validate(baseline, models, selected, predicted);
            var baseChecked = selected.stream().allMatch(BASELINE::equals) ? checked
                    : validate(baseline, baseline.columns(), Collections.nCopies(selected.size(), BASELINE), baseEstimate);
            if (checked.relativeError() > 0.20) warnings.add("validation-size-error-above-20-percent");
            if (budgetReached()) warnings.add("alternative-search-budget-reached");
            if (predicted.rowGroups() > 32) warnings.add("footer-model-samples-at-most-32-group-positions");
            return new ParquetPlan.LayoutResult(layout.id(), layout, "ok", "", List.copyOf(columns), predicted, baseEstimate,
                    checked, baseChecked, warnings.stream().distinct().toList());
        }
        ParquetPlan.Validation validate(Baseline baseline, List<RowGroupModel.Column> models,
                                        List<ParquetCandidate> choices, ParquetPlan.FileEstimate wholePrediction) throws IOException {
            Table table = input.validationTable();
            String scope = input.sampling().completeInput() ? "full-input" : "first-contiguous-sample-window";
            long predicted = wholePrediction.totalBytes();
            if (!input.sampling().completeInput()) {
                int tailRows = table.rowCount() % baseline.layout().rowGroupRows();
                ParquetProbe tail = tailRows == 0 ? null : write(PlanningInput.slice(table, table.rowCount() - tailRows, tailRows), choices, baseline.layout());
                List<RowGroupModel.Column> local = new ArrayList<>();
                for (int c = 0; c < models.size(); c++) local.add(new RowGroupModel.Column(models.get(c).groups(), tail == null ? null : tail.chunks().get(c)));
                predicted = RowGroupModel.estimate(baseline.footer(), local, table.rowCount(), baseline.layout()).totalBytes();
            }
            var actual = write(table, choices, baseline.layout());
            return new ParquetPlan.Validation(scope, table.rowCount(), predicted, actual.bytes(), error(predicted, actual.bytes()), true);
        }

    }
    private static double error(long predicted, long actual) { return Math.abs((double) predicted - actual) / actual; }
    private static Map<String, String> versions() {
        Map<String, String> result = new TreeMap<>();
        RunMetadata.environment().forEach((key, value) -> {
            if (value instanceof Map<?, ?> map) map.forEach((k, v) -> result.put(key + "." + k, v.toString()));
            else result.put(key, value.toString());
        });
        return Map.copyOf(result);
    }
}
