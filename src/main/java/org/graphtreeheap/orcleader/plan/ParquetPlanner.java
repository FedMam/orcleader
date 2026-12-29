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

    public ParquetPlan run(Path input, Path oracle) throws IOException { return run(input, oracle, null); }

    public ParquetPlan run(Path input, Path oracle, Path csvSchema) throws IOException {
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
            session.remainingColumnJobs = (int) baselines.stream().filter(Objects::nonNull).count() * data.sample().columns().size();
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
            if (!complete) stops.add(session.limited || session.budgetReached() ? "alternative-search-budget" : "unavailable-candidate-or-layout");
            var search = new ParquetPlan.Search(config.maxAlternativeEvaluations(), session.attempted, declared,
                    session.evaluated, complete, false, session.elapsedMillis(), session.writes, stops);
            var plan = new ParquetPlan(ParquetPlan.VERSION, ParquetPlan.MODEL, data.source(),
                    data.sample().columns().stream().map(c -> new ParquetPlan.Field(c.name(), ParquetPlan.ValueType.of(c.type()))).toList(),
                    versions(), new ParquetPlan.Settings(config.maxSampleBytes(), config.maxGroupProbes(), config.maxMillis(),
                            config.fullScan(), config.codecs()), data.sampling(), data.fullScan(), search, List.copyOf(results), selected.id(),
                    new ParquetPlan.Comparison("not-supplied", null, null, null, null, false));
            // The normalized search supplies one finalist per layout. Include its fixed baseline
            // when ranking real output; receipt/schema overhead can reverse their order.
            Finalist best = null;
            OutputForecast fallback = null;
            for (var layout : good) {
                var candidates = new ArrayList<ParquetPlan.LayoutResult>();
                candidates.add(layout);
                if (layout.columns().stream().anyMatch(c -> !BASELINE.equals(c.selected()))) candidates.add(baselineResult(layout));
                Finalist local = null;
                for (var candidate : candidates) {
                    var proposed = select(plan, candidate, null);
                    var forecast = outputForecast(input, proposed, data, directory, csvSchema, session);
                    if (candidate == selected) fallback = forecast;
                    if (forecast.available() && (local == null || forecast.totalBytes() < local.forecast().totalBytes())) {
                        local = new Finalist(candidate, forecast);
                    }
                }
                if (local != null) {
                    var warnings = new ArrayList<>(local.result().warnings());
                    warnings.add("production-rerank:layout-finalist-and-fixed-baseline; no global-optimum guarantee");
                    var r = local.result();
                    var result = new ParquetPlan.LayoutResult(r.id(), r.layout(), r.status(), r.reason(), r.columns(), r.predicted(),
                            r.baseline(), r.validation(), r.baselineValidation(), warnings);
                    plan = select(plan, result, null);
                    if (best == null || local.forecast().totalBytes() < best.forecast().totalBytes()) best = new Finalist(result, local.forecast());
                }
            }
            plan = select(plan, best == null ? selected : best.result(), best == null ? fallback : best.forecast());
            // Include production probes in search cost, while keeping normalized candidate counts.
            search = new ParquetPlan.Search(search.maxAlternativeEvaluations(), search.attemptedAlternatives(), search.declaredColumnCandidates(),
                    search.evaluatedColumnCandidates(), search.columnSearchComplete(), search.fullConfigurationSearchComplete(),
                    session.elapsedMillis(), session.writes, search.stopReasons());
            var comparison = oracle == null ? plan.oracleComparison() : OracleComparison.compare(plan, oracle);
            plan = new ParquetPlan(plan.schemaVersion(), plan.modelVersion(), plan.source(), plan.schema(), plan.versions(), plan.settings(),
                    plan.sampling(), plan.fullScan(), search, plan.layouts(), plan.selectedLayoutId(), comparison, plan.outputForecast());
            if (!data.source().sha256().equals(RunMetadata.source(input).get("sha256"))) throw new IOException("source changed while planning");
            return plan;
        } finally {
            try (var files = Files.walk(directory)) {
                for (Path path : files.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
            }
        }
    }

    private record Finalist(ParquetPlan.LayoutResult result, OutputForecast forecast) { }

    private static ParquetPlan.LayoutResult baselineResult(ParquetPlan.LayoutResult layout) {
        return new ParquetPlan.LayoutResult(layout.id(), layout.layout(), layout.status(), layout.reason(),
                layout.columns().stream().map(c -> new ParquetPlan.ColumnPlan(c.name(), BASELINE, c.alternatives())).toList(),
                layout.baseline(), layout.baseline(), layout.baselineValidation(), layout.baselineValidation(), layout.warnings());
    }

    private static ParquetPlan select(ParquetPlan plan, ParquetPlan.LayoutResult selected, OutputForecast forecast) {
        var layouts = plan.layouts().stream().map(r -> r.id().equals(selected.id()) ? selected : r).toList();
        return new ParquetPlan(plan.schemaVersion(), plan.modelVersion(), plan.source(), plan.schema(), plan.versions(), plan.settings(),
                plan.sampling(), plan.fullScan(), plan.search(), layouts, selected.id(), plan.oracleComparison(), forecast);
    }

    private OutputForecast outputForecast(Path path, ParquetPlan plan, PlanningInput input, Path directory, Path csvSchema, Session session) throws IOException {
        try {
            var target = org.graphtreeheap.orcleader.convert.OutputProbes.parquet(path, plan, csvSchema);
            var extraWarnings = new ArrayList<String>();
            if (!input.sampling().completeInput()) {
                long free = config.maxSampleBytes() - input.sample().columns().stream().mapToLong(org.graphtreeheap.orcleader.table.Column::retainedBytes).sum();
                long minimum = (64L + 16L * plan.selected().layout().rowGroupRows()) * plan.schema().size();
                if (free >= minimum) {
                    try { return stratifiedOutputForecast(path, plan, target, free, session); }
                    catch (IOException e) { extraWarnings.add("weighted-production-probes-unavailable:" + e); }
                } else extraWarnings.add("weighted-production-probes-payload-budget; original windows retained");
            }
            var layout = plan.selected().layout(); var probes = input.probes(layout, config.maxGroupProbes());
            var choices = plan.selected().columns().stream().map(ParquetPlan.ColumnPlan::selected).toList();
            var columns = new ArrayList<List<ParquetProbe.Chunk>>();
            for (int c = 0; c < choices.size(); c++) columns.add(new ArrayList<>());
            FileMetaData footer = null;
            for (var group : probes.groups()) {
                var measured = session.productionWrite(target, directory.resolve("production.parquet"), group, choices, layout, config.maxSampleBytes());
                footer = measured.footer();
                for (int c = 0; c < choices.size(); c++) columns.get(c).add(measured.chunks().get(c));
            }
            var tail = probes.tail() == null ? null : session.productionWrite(target, directory.resolve("production.parquet"), probes.tail(), choices, layout, config.maxSampleBytes());
            if (tail != null) footer = tail.footer();
            var models = new ArrayList<RowGroupModel.Column>();
            for (int c = 0; c < choices.size(); c++) models.add(new RowGroupModel.Column(columns.get(c), tail == null ? null : tail.chunks().get(c)));
            var e = RowGroupModel.estimate(footer, models, plan.source().rows(), layout);
            return new OutputForecast("ok", "output-schema-and-metadata-v1", e.rows(), e.dataBytes(), e.indexBytes(), e.footerBytes(), 12,
                    e.totalBytes(), plan.selected().predicted().totalBytes(), target.schema().toString(), java.util.stream.Stream.concat(probes.warnings().stream(), extraWarnings.stream()).toList());
        } catch (IOException | RuntimeException e) {
            return new OutputForecast("unavailable", "normalized-only", plan.source().rows(), 0, 0, 0, 0, 0,
                    plan.selected().predicted().totalBytes(), "", List.of(e.toString()));
        }
    }

    private OutputForecast stratifiedOutputForecast(Path path, ParquetPlan plan,
            org.graphtreeheap.orcleader.convert.OutputProbes.ParquetTarget target, long budget, Session session) throws IOException {
        var first = stratifiedOutputForecast(path, plan, target, budget, session, 0);
        if (first.checks().stream().anyMatch(c -> c.relativeError() > .20) && session.elapsedMillis() < config.maxMillis()) {
            try { return stratifiedOutputForecast(path, plan, target, budget, session, 1); }
            catch (IOException failure) {
                var warnings = new ArrayList<>(first.warnings()); warnings.add("regional-refinement-unavailable:" + failure.getMessage());
                return new OutputForecast(first.status(), first.scope(), first.rows(), first.dataBytes(), first.indexBytes(), first.footerBytes(),
                        first.framingBytes(), first.totalBytes(), first.normalizedBytes(), first.outputSchema(), warnings, first.windows(), first.groupWeights(), first.checks());
            }
        }
        return first;
    }
    private OutputForecast stratifiedOutputForecast(Path path, ParquetPlan plan,
            org.graphtreeheap.orcleader.convert.OutputProbes.ParquetTarget target, long budget, Session session, int refinement) throws IOException {
        var layout = plan.selected().layout();
        long fitBudget = budget - budget / 3;
        double bytesPerRow = (double) plan.schema().size() * 16;
        // The retained initial sample also accounts for variable-length values.
        var initial = session.input.sample();
        bytesPerRow = Math.max(bytesPerRow, initial.columns().stream().mapToLong(org.graphtreeheap.orcleader.table.Column::retainedBytes).sum() / (double) initial.rowCount());
        int multiplier = refinement == 0 ? 4 : 8;
        int cap = (int) Math.min((long) config.sample().maxRows() * multiplier,
                Math.max(1, (fitBudget - 64L * plan.schema().size()) / (bytesPerRow * 1.25)));
        int windowsRequested = Math.min(config.sample().windows() * multiplier, Math.max(1, cap / layout.rowGroupRows()));
        var sample = OrcSampling.read(path, plan.source().rows(), new org.graphtreeheap.orcleader.corpus.SampleSpec(cap,
                windowsRequested), fitBudget, plan.source().csvOptions(), layout.rowGroupRows(), refinement);
        var choices = plan.selected().columns().stream().map(ParquetPlan.ColumnPlan::selected).toList();
        var columns = new ArrayList<List<ParquetProbe.Chunk>>(); var weights = new ArrayList<Double>();
        var windows = new ArrayList<org.graphtreeheap.orcleader.table.SampleWindow>();
        for (int c = 0; c < choices.size(); c++) columns.add(new ArrayList<>());
        long[] fitted = new long[sample.regions().size()];
        ParquetProbe tail = null; FileMetaData footer = null;
        Path file = Files.createTempFile(config.tempDir(), "production-", ".parquet"); Files.delete(file);
        try {
            if (sample.table().rowCount() == plan.source().rows()) {
                var measured = session.productionWrite(target, file, sample.table(), choices, layout, budget);
                long data = 0, index = 0;
                for (var group : measured.footer().getRow_groups()) for (var chunk : group.getColumns()) {
                    data = Math.addExact(data, chunk.getMeta_data().getTotal_compressed_size());
                    if (chunk.isSetColumn_index_length()) index = Math.addExact(index, chunk.getColumn_index_length());
                    if (chunk.isSetOffset_index_length()) index = Math.addExact(index, chunk.getOffset_index_length());
                }
                var complete = new org.graphtreeheap.orcleader.table.SampleWindow(0, sample.table().rowCount(), 0, -1, 0, "production-complete-input");
                return new OutputForecast("ok", "output-schema-and-metadata-v1", plan.source().rows(), data, index, measured.bytes() - data - index - 12,
                        12, measured.bytes(), plan.selected().predicted().totalBytes(), target.schema().toString(),
                        List.of("production-probe-covered-complete-source; measured candidate, not an exhaustive oracle"), List.of(complete), List.of());
            }
            for (int r = 0; r < sample.regions().size(); r++) {
                var window = sample.table().window(r); var position = sample.table().sampleWindows().get(r);
                long full = sample.regions().get(r).rows() / layout.rowGroupRows();
                if (full > 0) {
                    if (window.rowCount() < layout.rowGroupRows()) throw new IOException("no full output group in stratum");
                    var measured = session.productionWrite(target, file, PlanningInput.slice(window, 0, layout.rowGroupRows()), choices, layout, budget); footer = measured.footer();
                    fitted[r] = measured.chunks().stream().mapToLong(c -> c.dataBytes() + c.indexBytes()).sum();
                    for (int c = 0; c < choices.size(); c++) columns.get(c).add(measured.chunks().get(c)); weights.add((double) full);
                    windows.add(new org.graphtreeheap.orcleader.table.SampleWindow(windows.size() * layout.rowGroupRows(), layout.rowGroupRows(), position.sourceRowStart(), -1, r, "weighted-production-row-group"));
                }
                int tailRows = (int) (plan.source().rows() % layout.rowGroupRows());
                if (tailRows > 0 && position.sourceRowStart() + position.rows() == plan.source().rows()) {
                    tail = session.productionWrite(target, file, PlanningInput.slice(window, window.rowCount() - tailRows, tailRows), choices, layout, budget); footer = tail.footer();
                    windows.add(new org.graphtreeheap.orcleader.table.SampleWindow(windows.stream().mapToInt(org.graphtreeheap.orcleader.table.SampleWindow::rows).sum(), tailRows, plan.source().rows() - tailRows, -1, r, "production-source-tail"));
                }
            }
            if (plan.source().rows() % layout.rowGroupRows() > 0 && tail == null) throw new IOException("unobserved production tail");
            var models = new ArrayList<RowGroupModel.Column>();
            for (int c = 0; c < choices.size(); c++) models.add(new RowGroupModel.Column(columns.get(c), tail == null ? null : tail.chunks().get(c), weights));
            var e = RowGroupModel.estimate(footer, models, plan.source().rows(), layout);
            var checks = new ArrayList<ForecastCheck>();
            var warnings = new ArrayList<String>();
            warnings.add("payload-stratified-production-groups; no calibrated uncertainty interval");
            long available = budget - sample.table().columns().stream().mapToLong(org.graphtreeheap.orcleader.table.Column::retainedBytes).sum();
            try {
                var validation = ProbeValidation.sample(path, plan.source().rows(), sample.regions(), sample.table(),
                        layout.rowGroupRows(), config.maxGroupProbes(), available, plan.source().csvOptions());
                if (validation != null) for (int i = 0; i < validation.sampleWindows().size(); i++) {
                    var position = validation.sampleWindows().get(i);
                    var measured = session.productionWrite(target, file, validation.window(i), choices, layout, available);
                    checks.add(new ForecastCheck(position.sourceUnit(), position.sourceRowStart(), position.rows(), fitted[position.sourceUnit()],
                            measured.chunks().stream().mapToLong(c -> c.dataBytes() + c.indexBytes()).sum()));
                }
            } catch (IOException failure) { warnings.add("independent-validation-unavailable:" + failure.getMessage()); }
            if (checks.isEmpty()) warnings.add("independent-validation-payload-budget-or-region-coverage");
            if (checks.stream().anyMatch(c -> c.relativeError() > .20)) {
                warnings.add("independent-region-check-error-above-20-percent; unreliable extrapolation");
            }
            if (refinement > 0) warnings.add("adaptive-regional-refinement; independent checks excluded from fit");
            return new OutputForecast("ok", "output-schema-and-metadata-v1", e.rows(), e.dataBytes(), e.indexBytes(), e.footerBytes(), 12, e.totalBytes(),
                    plan.selected().predicted().totalBytes(), target.schema().toString(), warnings, windows, weights, checks);
        } finally { Files.deleteIfExists(file); }
    }

    private record Baseline(ParquetLayout layout, PlanningInput.Probes probes, FileMetaData footer,
                            List<RowGroupModel.Column> columns) { }

    private final class Session {
        private final PlanningInput input;
        private final Path file;
        private final long started = System.nanoTime();
        private int attempted, failures;
        private int remainingColumnJobs;
        private boolean limited;
        private long evaluated, writes;
        Session(PlanningInput input, Path directory) { this.input = input; file = directory.resolve("probe.parquet"); }
        long elapsedMillis() { return (System.nanoTime() - started) / 1_000_000; }
        boolean budgetReached() { return attempted >= config.maxAlternativeEvaluations() || elapsedMillis() >= config.maxMillis(); }

        ParquetProbe write(Table table, List<ParquetCandidate> choices, ParquetLayout layout) throws IOException {
            writes++;
            return ParquetProbe.write(file, table, choices, layout.writerLayout(), config.maxSampleBytes());
        }

        ParquetProbe productionWrite(org.graphtreeheap.orcleader.convert.OutputProbes.ParquetTarget target, Path path,
                                     Table table, List<ParquetCandidate> choices, ParquetLayout layout, long budget) throws IOException {
            writes++;
            return target.write(path, table, choices, layout, budget);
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
                int remaining = Math.max(0, config.maxAlternativeEvaluations() - attempted);
                int columnStop = attempted + (int) ((remaining + (long) remainingColumnJobs - 1) / Math.max(1, remainingColumnJobs));
                remainingColumnJobs--;
                String name = input.sample().columns().get(c).name();
                List<ParquetPlan.Alternative> alternatives = new ArrayList<>();
                long best = currentFileBytes;
                var initial = models.get(c);
                alternatives.add(new ParquetPlan.Alternative(BASELINE, "ok", "fixed baseline", initial.estimate(input.source().rows(), layout, false), best));
                RowGroupModel.Column bestModel = initial;
                ParquetCandidate bestChoice = BASELINE;
                var codecs = new ArrayList<>(config.codecs());
                codecs.sort(Comparator.comparingInt(codec -> codec.codec() == CompressionCodecName.ZSTD ? 0 : codec.codec() == CompressionCodecName.SNAPPY ? 1 : 2));
                for (Encoding encoding : MatrixRunner.parquetEncodings(input.sample().columns().get(c).type())) {
                    for (CodecSpec codec : codecs) {
                        var candidate = new ParquetCandidate(encoding, codec.codec(), codec.level());
                        if (candidate.equals(BASELINE)) continue;
                        if (budgetReached() || attempted >= columnStop) {
                            limited = true;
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
