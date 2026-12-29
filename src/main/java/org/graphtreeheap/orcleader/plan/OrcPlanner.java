package org.graphtreeheap.orcleader.plan;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.*;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.convert.OutputProbes;
import org.graphtreeheap.orcleader.corpus.OrcTableReader;
import org.graphtreeheap.orcleader.runtime.RunMetadata;
import org.graphtreeheap.orcleader.table.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** Weighted contiguous regions, native stripe boundaries and bounded geometric prefix probes. */
public final class OrcPlanner {
    private final PlannerConfig config;
    private final List<OrcConfiguration> space;
    public OrcPlanner(PlannerConfig config) { this(config, OrcConfiguration.defaults()); }
    public OrcPlanner(PlannerConfig config, List<OrcConfiguration> space) {
        this.config = config; this.space = List.copyOf(space);
        if (space.isEmpty() || !space.get(0).equals(space.get(0).baseline()) || new HashSet<>(space).size() != space.size()) throw new IllegalArgumentException("ORC search requires a unique space starting with the baseline");
    }
    public OrcPlan run(Path input) throws IOException { return run(input, null); }
    public OrcPlan run(Path input, Path csvSchema) throws IOException {
        long started = System.nanoTime();
        var first = runOnce(input, csvSchema);
        if (!first.sampling().completeInput() && first.evidence().checks().stream().anyMatch(c -> c.relativeError() > .20)
                && config.sample().windows() < 16 && elapsed(started) < config.maxMillis()) {
            var sample = new org.graphtreeheap.orcleader.corpus.SampleSpec(config.sample().maxRows(), Math.min(16, config.sample().windows() * 4));
            var refinedConfig = new PlannerConfig(sample, config.maxSampleBytes(), config.layouts(), config.codecs(), config.maxGroupProbes(),
                    config.maxAlternativeEvaluations(), Math.max(1, config.maxMillis() - elapsed(started)), config.fullScan(), config.csvOptions(), config.tempDir());
            var refined = new OrcPlanner(refinedConfig, space).runOnce(input, csvSchema);
            if (!first.source().sha256().equals(refined.source().sha256())) throw new IOException("source changed during adaptive planning");
            var warnings = new ArrayList<>(refined.warnings());
            warnings.add("adaptive-regional-refinement; independent checks excluded from fit");
            return new OrcPlan(refined.schemaVersion(), refined.format(), refined.modelVersion(), refined.source(), refined.schema(), refined.versions(),
                    refined.sampling(), refined.fullScan(), refined.maxSampleBytes(), config.maxMillis(), refined.maxCandidates(), refined.candidateSpace(),
                    refined.trials(), refined.selectedTrial(), refined.searchComplete(), elapsed(started), warnings, refined.evidence());
        }
        return first;
    }
    private OrcPlan runOnce(Path input, Path csvSchema) throws IOException {
        var data = PlanningInput.read(input, config, true);
        var regions = data.strata().stream().map(r -> new OrcPlan.Region(r.start(), r.rows())).toList();
        var fields = data.sample().columns().stream().map(c -> new ParquetPlan.Field(c.name(), ParquetPlan.ValueType.of(c.type()))).toList();
        var versions = new TreeMap<String, String>();
        RunMetadata.environment().forEach((key, value) -> {
            if (value instanceof Map<?, ?> map) map.forEach((k, v) -> versions.put(key + "." + k, v.toString())); else versions.put(key, value.toString());
        });
        var draft = new OrcPlan(1, "orc", OrcPlan.MODEL, data.source(), fields, versions, data.sampling(), data.fullScan(),
                config.maxSampleBytes(), config.maxMillis(), config.maxAlternativeEvaluations(), space, List.of(), 0, false, 0, List.of(), new OrcPlan.Evidence("planning", "", regions, 0, 0, List.of(), data.maxRowBytes()));
        Files.createDirectories(config.tempDir()); Path directory = Files.createTempDirectory(config.tempDir(), "orc-plan-");
        long start = System.nanoTime(); var trials = new ArrayList<OrcPlan.Trial>(); var warnings = new ArrayList<String>();
        String scope = "output-schema-and-metadata-v1", outputSchema = "";
        try {
            // Admission is shared with convert. Unsupported targets retain explicitly normalized measurement support.
            boolean production = true;
            try { outputSchema = OutputProbes.orc(input, draft, space.get(0), csvSchema).schema().toString(); }
            catch (IOException | RuntimeException e) { production = false; scope = "normalized-only"; warnings.add("output-forecast-unavailable:" + e); }
            for (int i = 0; i < space.size(); i++) {
                if (i > 0 && (i > config.maxAlternativeEvaluations() || elapsed(start) >= config.maxMillis())) break;
                var choice = space.get(i);
                try {
                    var target = production ? OutputProbes.orc(input, draft, choice, csvSchema) : normalized(data.sample(), draft.stripeRowCap());
                    trials.add(measure(data, regions, target, choice, directory));
                } catch (IOException | RuntimeException | LinkageError e) { trials.add(new OrcPlan.Trial(choice, "unavailable", reason(e), 0, 0, 0, 0, null, List.of())); }
            }
            int calibrationRows = 0;
            if (!data.sampling().completeInput() && trials.stream().anyMatch(OrcPlanner::needsCalibration) && elapsed(start) < config.maxMillis()) {
                long retained = data.sample().columns().stream().mapToLong(Column::retainedBytes).sum();
                long free = config.maxSampleBytes() - retained;
                int count = (int) Math.min(config.sample().maxRows(), Math.floor((double) data.sample().rowCount() * Math.max(0, free - 64L * fields.size()) / Math.max(1, retained)));
                count = (int) Math.min(count, data.source().rows());
                if (count > data.sampling().windows().stream().mapToInt(SampleWindow::rows).max().orElse(0)) {
                    long from = data.source().rows() - count;
                    try {
                        var calibration = PlanningSample.readIntervals(input, data.source().rows(), List.of(new SampleWindow(0, count, from, -1, -1, "orc-coalesced-tail-calibration")), free, data.source().csvOptions(), true);
                        calibrationRows = count;
                        for (int i = 0; i < trials.size() && elapsed(start) < config.maxMillis(); i++) {
                            var old = trials.get(i); if (!needsCalibration(old)) continue;
                            var target = production ? OutputProbes.orc(input, draft, old.configuration(), csvSchema) : normalized(data.sample(), draft.stripeRowCap());
                            var measured = writeProbe(-1, from, calibration, target, old.configuration(), directory, free);
                            var probes = new ArrayList<>(old.probes()); probes.add(measured.probe());
                            var estimate = OrcStripeModel.estimate(probes, regions, data.source().rows(), draft.stripeRowCap());
                            trials.set(i, new OrcPlan.Trial(old.configuration(), old.status(), old.reason(), estimate.totalBytes(), old.probeBytes(), old.probeRows(), old.probeStripes(), estimate, old.actualEncodings(), probes));
                        }
                    } catch (IOException | RuntimeException e) { warnings.add("coalesced-calibration-unavailable:" + e); }
                }
            }
            int best = OrcCandidateRanking.select(trials, regions, data.sampling().completeInput());
            if (best < 0) throw new IOException("no usable ORC configuration: " + trials);
            boolean complete = trials.size() == space.size() && trials.stream().allMatch(t -> "ok".equals(t.status()));
            warnings.add("selection: conservative closed-prefix growth score; not a confidence bound or global optimum claim");
            warnings.add("ORC adapts encodings; stripe size is a soft target; no calibrated uncertainty interval");
            if (production) warnings.add("receipt uses a fixed high-entropy SHA-sized placeholder; compressed tail may differ by a few bytes");
            if (!data.sampling().completeInput()) {
                warnings.add("weighted-payload-strata; separate source windows; geometric prefixes share a source region and are not independent samples");
                if (trials.get(best).probes().stream().flatMap(p -> p.stripes().stream()).noneMatch(OrcPlan.Stripe::natural)) warnings.add("insufficient-stripe-coverage: no natural stripe boundary observed; marginal-growth extrapolation");
            }
            if (!complete) warnings.add("candidate search incomplete: budget reached or unavailable configurations");
            if (OrcCandidateRanking.coverage(trials.get(best), regions.size(), data.sampling().completeInput()) < regions.size()) {
                warnings.add("insufficient-stripe-coverage: some regions lack observed natural growth; unreliable extrapolation");
            }
            var checks = new ArrayList<ForecastCheck>();
            if (!data.sampling().completeInput() && production) {
                long free = config.maxSampleBytes() - data.sample().columns().stream().mapToLong(Column::retainedBytes).sum();
                int probeRows = trials.get(best).probes().stream().filter(p -> p.region() >= 0).mapToInt(OrcPlan.Probe::rows).min().orElse(1);
                try {
                    var validation = ProbeValidation.sample(input, data.source().rows(), data.strata(), data.sample(), probeRows,
                            config.maxGroupProbes(), free, data.source().csvOptions());
                    if (validation != null) for (int i = 0; i < validation.sampleWindows().size(); i++) {
                        var position = validation.sampleWindows().get(i);
                        var fitted = trials.get(best).probes().stream().filter(p -> p.region() == position.sourceUnit())
                                .min(Comparator.comparingLong(p -> Math.abs((long) p.rows() - position.rows()))).orElseThrow();
                        var target = OutputProbes.orc(input, draft, trials.get(best).configuration(), csvSchema);
                        var actual = writeProbe(-2, position.sourceRowStart(), validation.window(i), target, trials.get(best).configuration(), directory, free).probe();
                        long predicted = (long) Math.ceil((fitted.dataBytes() + fitted.indexBytes()) * (double) position.rows() / fitted.rows());
                        checks.add(new ForecastCheck(position.sourceUnit(), position.sourceRowStart(), position.rows(), predicted, actual.dataBytes() + actual.indexBytes()));
                    }
                } catch (IOException failure) { warnings.add("independent-validation-unavailable:" + failure.getMessage()); }
                if (checks.isEmpty()) warnings.add("independent-validation-payload-budget-or-region-coverage");
                if (checks.stream().anyMatch(c -> c.relativeError() > .20)) warnings.add("independent-region-check-error-above-20-percent; unreliable extrapolation");
            }
            var plan = new OrcPlan(1, "orc", OrcPlan.MODEL, data.source(), fields, versions, data.sampling(), data.fullScan(),
                    config.maxSampleBytes(), config.maxMillis(), config.maxAlternativeEvaluations(), space, trials, best, complete,
                    elapsed(start), warnings, new OrcPlan.Evidence(scope, outputSchema, regions, config.sample().maxRows(), calibrationRows, checks, data.maxRowBytes()));
            OrcPlanIO.validate(plan);
            if (!data.source().sha256().equals(RunMetadata.source(input).get("sha256"))) throw new IOException("source changed while planning");
            return plan;
        } finally { try (var files = Files.walk(directory)) { for (var path : files.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path); } }
    }
    private OrcPlan.Trial measure(PlanningInput data, List<OrcPlan.Region> regions, OutputProbes.OrcTarget target,
                                  OrcConfiguration choice, Path directory) throws IOException {
        var evidence = new ArrayList<OrcPlan.Probe>(); var encodings = new ArrayList<Set<String>>();
        for (var ignored : data.sample().columns()) encodings.add(new TreeSet<>());
        long bytes = 0, rows = 0, stripes = 0;
        for (int r = 0; r < regions.size(); r++) {
            var window = data.sampling().completeInput() ? data.sample() : data.sample().window(r);
            long sourceStart = data.sampling().completeInput() ? 0 : data.sampling().windows().get(r).sourceRowStart();
            var lengths = new TreeSet<Integer>(); lengths.add(window.rowCount());
            if (!data.sampling().completeInput() && window.rowCount() >= 4) {
                lengths.add(Math.max(1, window.rowCount() / 4)); lengths.add(Math.max(2, window.rowCount() / 2));
            }
            int measuredRows = 0; long measuredBytes = 0, measuredStripes = 0;
            for (int length : lengths) {
                var probe = PlanningInput.slice(window, 0, length);
                var result = writeProbe(r, sourceStart, probe, target, choice, directory, config.maxSampleBytes());
                var measured = result.inspection(); evidence.add(result.probe());
                measuredRows = length; measuredBytes = measured.bytes(); measuredStripes = measured.stripes();
                for (int c = 0; c < encodings.size(); c++) encodings.get(c).addAll(measured.encodings().get(c));
                var local = evidence.stream().filter(p -> p.region() == evidence.get(evidence.size() - 1).region()).toList();
                // Always retain a full last window: it observes the actual source tail.
                if (r < regions.size() - 1 && local.size() >= 2 && length < window.rowCount() && stable(local)) break;
            }
            bytes = Math.addExact(bytes, measuredBytes); rows += measuredRows; stripes += measuredStripes;
        }
        OrcPlan.Estimate estimate;
        if (data.sampling().completeInput()) {
            var p = evidence.get(0); estimate = new OrcPlan.Estimate(p.dataBytes(), p.indexBytes(), p.stripeFooterBytes(), p.tailBytes(), 3, p.stripes().size());
        } else estimate = OrcStripeModel.estimate(evidence, regions, data.source().rows(), target.stripeRowCap());
        return new OrcPlan.Trial(choice, "ok", "", estimate.totalBytes(), bytes, rows, stripes, estimate,
                encodings.stream().map(List::copyOf).toList(), evidence);
    }
    private record Measured(OrcPlan.Probe probe, OrcInspection inspection) { }
    private Measured writeProbe(int region, long sourceStart, Table probe, OutputProbes.OrcTarget target,
                                OrcConfiguration choice, Path directory, long budget) throws IOException {
        Path file = directory.resolve("probe.orc"); Files.deleteIfExists(file); OrcPlan.Probe evidence;
        var writer = new OrcStream(file, target.schema(), choice, target.metadata(), Integer.MAX_VALUE,
                Math.min(4L << 20, config.maxSampleBytes()), config.maxSampleBytes(), target.stripeRowCap());
        try (writer) { writer.accept(probe); }
        var measured = OrcInspection.read(file, Long.MAX_VALUE, Integer.MAX_VALUE);
        if (!OracleInput.read(file, null, probe.rowCount(), budget).columns().equals(probe.columns())) throw new IOException("ORC probe full decoded values mismatch");
        try (var reader = OrcFile.createReader(new org.apache.hadoop.fs.Path(file.toAbsolutePath().toString()), OrcFile.readerOptions(new Configuration()))) {
            var nativeTail = reader.getFileTail(); var ps = nativeTail.getPostscript(); var footer = nativeTail.getFooter();
            long entries = footer.getStripesList().stream().mapToLong(OrcProto.StripeInformation::getSerializedSize).sum();
            double perStripe = ((double) entries * ps.getFooterLength() / Math.max(1, footer.getSerializedSize()) + ps.getMetadataLength() + ps.getStripeStatisticsLength()) / measured.stripes();
            var parts = new ArrayList<OrcPlan.Stripe>(); var natural = writer.naturalStripes();
            if (natural.size() != reader.getStripes().size()) throw new IOException("stripe callback evidence mismatch");
            for (int s = 0; s < natural.size(); s++) { var stripe = reader.getStripes().get(s); parts.add(new OrcPlan.Stripe(stripe.getNumberOfRows(), stripe.getDataLength(), stripe.getIndexLength(), stripe.getFooterLength(), natural.get(s))); }
            evidence = new OrcPlan.Probe(region, sourceStart, probe.rowCount(), measured.dataBytes(), measured.indexBytes(), measured.stripeFooterBytes(), measured.tailBytes(), parts, perStripe);
        }
        return new Measured(evidence, measured);
    }
    private static boolean needsCalibration(OrcPlan.Trial trial) {
        if (!"ok".equals(trial.status()) || trial.probes().stream().flatMap(p -> p.stripes().stream()).anyMatch(OrcPlan.Stripe::natural)) return false;
        return OrcStripeModel.homogeneous(trial.probes());
    }
    private static boolean stable(List<OrcPlan.Probe> series) {
        var a = series.get(series.size() - 2); var b = series.get(series.size() - 1);
        if (a.stripes().stream().noneMatch(OrcPlan.Stripe::natural) || b.stripes().stream().noneMatch(OrcPlan.Stripe::natural)) return false;
        double first = (double) (a.dataBytes() + a.indexBytes()) / a.rows(), last = (double) (b.dataBytes() + b.indexBytes()) / b.rows();
        return Math.abs(first - last) <= Math.max(1e-9, last) * .10;
    }
    private static OutputProbes.OrcTarget normalized(Table table, long stripeRowCap) {
        var schema = TypeDescription.createStruct(); var metadata = new TreeMap<String, byte[]>();
        for (var c : table.columns()) { schema.addField(c.name(), OrcColumnWriter.orcType(c.type())); if (c.type().isTimestamp()) metadata.put(OrcTableReader.TIMESTAMP_UNIT_KEY + "." + c.name(), (c.type().kind() == ColumnType.Kind.TIMESTAMP_MILLIS ? "millis" : "micros").getBytes(StandardCharsets.UTF_8)); }
        return new OutputProbes.OrcTarget(schema, metadata, stripeRowCap);
    }
    private static long elapsed(long start) { return (System.nanoTime() - start) / 1000000; }
    private static String reason(Throwable failure) {
        var reasons = new ArrayList<String>(); for (Throwable cause = failure; cause != null && reasons.size() < 8; cause = cause.getCause()) reasons.add(cause.toString());
        return String.join("; caused by: ", reasons);
    }
}
