package org.graphtreeheap.orcleader.plan;

import org.apache.orc.TypeDescription;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.corpus.OrcTableReader;
import org.graphtreeheap.orcleader.runtime.RunMetadata;
import org.graphtreeheap.orcleader.table.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** Measures whole, jointly encoded windows; never splices distant windows into artificial stripes. */
public final class OrcPlanner {
    private final PlannerConfig config;
    private final List<OrcConfiguration> space;
    public OrcPlanner(PlannerConfig config) { this(config, OrcConfiguration.defaults()); }
    public OrcPlanner(PlannerConfig config, List<OrcConfiguration> space) {
        this.config = config; this.space = List.copyOf(space);
        if (space.isEmpty() || !space.get(0).equals(space.get(0).baseline()) || new HashSet<>(space).size() != space.size()) {
            throw new IllegalArgumentException("ORC search requires a unique space starting with the baseline");
        }
    }
    public OrcPlan run(Path input) throws IOException {
        var data = PlanningInput.read(input, config);
        Files.createDirectories(config.tempDir());
        Path directory = Files.createTempDirectory(config.tempDir(), "orc-plan-");
        long start = System.nanoTime(); var trials = new ArrayList<OrcPlan.Trial>();
        try {
            List<Table> probes = data.sampling().completeInput() ? List.of(data.sample())
                    : data.sample().sampleWindows().stream().map(w -> PlanningInput.slice(data.sample(), w.sampleStart(), w.rows())).toList();
            for (int i = 0; i < space.size(); i++) {
                if (i > 0 && (i > config.maxAlternativeEvaluations() || (System.nanoTime() - start) / 1000000 >= config.maxMillis())) break;
                OrcConfiguration choice = space.get(i);
                try { trials.add(measure(probes, data.source().rows(), choice, directory)); }
                catch (IOException | RuntimeException | LinkageError e) {
                    trials.add(new OrcPlan.Trial(choice, "unavailable", reason(e), 0, 0, 0, 0, null, List.of()));
                }
            }
            int best = -1;
            for (int i = 0; i < trials.size(); i++) if ("ok".equals(trials.get(i).status())
                    && (best < 0 || trials.get(i).predictedBytes() < trials.get(best).predictedBytes())) best = i;
            if (best < 0) throw new IOException("no usable ORC configuration: " + trials);
            boolean complete = trials.size() == space.size() && trials.stream().allMatch(t -> "ok".equals(t.status()));
            var warnings = new ArrayList<String>();
            warnings.add("minimum of declared candidates by probe estimate; no global optimum claim");
            warnings.add("ORC adapts integer encodings and may fall back from dictionary; no per-column codec selection");
            warnings.add("stripe size is a soft writer target; compression block size is enforced");
            warnings.add("prediction uses normalized schema and timestamp metadata; conversion preserves additional source metadata");
            if (!data.sampling().completeInput() && trials.get(best).probeStripes() <= probes.size()) warnings.add("insufficient-stripe-coverage: no native stripe boundary observed before probe close; increase --sample-rows or reduce --windows");
            if (!data.sampling().completeInput()) warnings.add("extrapolation from separate source windows; unobserved stripe boundaries/dictionary growth; no calibrated uncertainty interval");
            if (!complete) warnings.add("candidate search incomplete: budget reached or unavailable configurations; no global optimum claim");
            var versions = new TreeMap<String, String>();
            RunMetadata.environment().forEach((key, value) -> {
                if (value instanceof Map<?, ?> map) map.forEach((k, v) -> versions.put(key + "." + k, v.toString()));
                else versions.put(key, value.toString());
            });
            var plan = new OrcPlan(1, "orc", OrcPlan.MODEL, data.source(), data.sample().columns().stream()
                    .map(c -> new ParquetPlan.Field(c.name(), ParquetPlan.ValueType.of(c.type()))).toList(), versions, data.sampling(),
                    data.fullScan(), config.maxSampleBytes(), config.maxMillis(), config.maxAlternativeEvaluations(), space,
                    trials, best, complete, (System.nanoTime() - start) / 1000000, warnings);
            OrcPlanIO.validate(plan);
            if (!data.source().sha256().equals(RunMetadata.source(input).get("sha256"))) throw new IOException("source changed while planning");
            return plan;
        } finally {
            try (var files = Files.walk(directory)) { for (var path : files.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path); }
        }
    }
    private OrcPlan.Trial measure(List<Table> probes, long sourceRows, OrcConfiguration choice, Path directory) throws IOException {
        long bytes = 0, rows = 0, stripes = 0, data = 0, indexes = 0, footers = 0, tails = 0;
        double stripeTailBytes = 0;
        var encodings = new ArrayList<Set<String>>();
        for (int c = 0; c < probes.get(0).columns().size(); c++) encodings.add(new TreeSet<>());
        Path file = directory.resolve("probe.orc");
        for (var probe : probes) {
            Files.deleteIfExists(file);
            var schema = TypeDescription.createStruct(); var metadata = new TreeMap<String, byte[]>();
            for (var column : probe.columns()) {
                schema.addField(column.name(), OrcColumnWriter.orcType(column.type()));
                if (column.type().isTimestamp()) metadata.put(OrcTableReader.TIMESTAMP_UNIT_KEY + "." + column.name(),
                        (column.type().kind() == ColumnType.Kind.TIMESTAMP_MILLIS ? "millis" : "micros").getBytes(StandardCharsets.UTF_8));
            }
            try (var writer = new OrcStream(file, schema, choice, metadata, Integer.MAX_VALUE, Math.min(4L << 20, config.maxSampleBytes()), config.maxSampleBytes())) { writer.accept(probe); }
            var measured = OrcInspection.read(file, Long.MAX_VALUE, Integer.MAX_VALUE);
            var decoded = OracleInput.read(file, null, probe.rowCount(), config.maxSampleBytes());
            if (!decoded.columns().equals(probe.columns())) throw new IOException("ORC probe full decoded values mismatch");
            bytes = Math.addExact(bytes, measured.bytes()); rows += probe.rowCount(); stripes += measured.stripes();
            data = Math.addExact(data, measured.dataBytes()); indexes = Math.addExact(indexes, measured.indexBytes());
            footers = Math.addExact(footers, measured.stripeFooterBytes());
            try (var reader = org.apache.orc.OrcFile.createReader(new org.apache.hadoop.fs.Path(file.toAbsolutePath().toString()),
                    org.apache.orc.OrcFile.readerOptions(new org.apache.hadoop.conf.Configuration()))) {
                var nativeTail = reader.getFileTail(); var ps = nativeTail.getPostscript(); var footer = nativeTail.getFooter();
                long entries = footer.getStripesList().stream().mapToLong(org.apache.orc.OrcProto.StripeInformation::getSerializedSize).sum();
                stripeTailBytes += (double) entries * ps.getFooterLength() / Math.max(1, footer.getSerializedSize())
                        + ps.getMetadataLength() + ps.getStripeStatisticsLength();
            }
            tails = Math.addExact(tails, measured.tailBytes());
            for (int c = 0; c < encodings.size(); c++) encodings.get(c).addAll(measured.encodings().get(c));
        }
        long estimatedStripes = scaled(stripes, sourceRows, rows);
        long estimatedTail = Math.max(1, (long) Math.ceil((double) tails / probes.size()
                + stripeTailBytes / stripes * (estimatedStripes - (double) stripes / probes.size())));
        var estimate = new OrcPlan.Estimate(scaled(data, sourceRows, rows), scaled(indexes, sourceRows, rows),
                scaled(footers, sourceRows, rows), estimatedTail, 3, estimatedStripes);
        if (sourceRows == rows && probes.size() == 1) estimate = new OrcPlan.Estimate(data, indexes, footers, tails, 3, stripes);
        long predicted = estimate.totalBytes();
        return new OrcPlan.Trial(choice, "ok", "", predicted, bytes, rows, stripes, estimate, encodings.stream().map(List::copyOf).toList());
    }
    private static long scaled(long value, long sourceRows, long rows) throws IOException {
        double estimate = Math.ceil((double) value * sourceRows / rows);
        if (!Double.isFinite(estimate) || estimate >= Long.MAX_VALUE) throw new IOException("ORC size prediction overflow");
        return (long) estimate;
    }
    private static String reason(Throwable failure) {
        var reasons = new ArrayList<String>();
        for (Throwable cause = failure; cause != null && reasons.size() < 8; cause = cause.getCause()) reasons.add(cause.toString());
        return String.join("; caused by: ", reasons);
    }
}
