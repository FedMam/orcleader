package org.graphtreeheap.orcleader.plan;

import org.graphtreeheap.orcleader.bench.CodecSpec;
import org.graphtreeheap.orcleader.bench.ParquetCandidate;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.graphtreeheap.orcleader.bench.MatrixRunner;
import org.graphtreeheap.orcleader.report.ReportFiles;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;

/** Strict, bounded loading and atomic publication of versioned plans. */
public final class PlanIO {
    private static final int MAX_BYTES = 16 * 1024 * 1024;
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT);
    private PlanIO() { }
    public static void write(ParquetPlan plan, Path target) throws IOException {
        validate(plan);
        String encoded = JSON.writerWithDefaultPrettyPrinter().writeValueAsString(plan) + "\n";
        if (encoded.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MAX_BYTES) throw new IOException("plan exceeds JSON size limit");
        ReportFiles.write(Path.of(plan.source().path()), target, encoded);
    }
    public static ParquetPlan read(Path path) throws IOException {
        var root = readJson(path);
        if (!root.path("schemaVersion").isIntegralNumber() || !root.path("schemaVersion").canConvertToInt()
                || root.path("schemaVersion").intValue() != ParquetPlan.VERSION) throw new IOException("unsupported plan schemaVersion");
        ParquetPlan plan = JSON.treeToValue(root, ParquetPlan.class);
        validate(plan);
        return plan;
    }
    public static com.fasterxml.jackson.databind.JsonNode readJson(Path path) throws IOException {
        byte[] bytes;
        try (var input = Files.newInputStream(path)) { bytes = input.readNBytes(MAX_BYTES + 1); }
        if (bytes.length > MAX_BYTES) throw new IOException("plan exceeds JSON size limit");
        try (var parser = JSON.createParser(bytes)) {
            int depth = 0;
            while (parser.nextToken() != null) {
                if (parser.currentToken().isStructStart() && ++depth > 64) throw new IOException("plan JSON nesting limit exceeded");
                if (parser.currentToken().isStructEnd()) depth--;
            }
        }
        var root = JSON.readTree(bytes);
        if (root == null || !root.isObject()) throw new IOException("expected a JSON report object");
        return root;
    }
    static ObjectMapper json() { return JSON; }

    private static void require(boolean valid, String message) {
        if (!valid) throw new IllegalArgumentException(message);
    }

    private static void validate(ParquetPlan plan) throws IOException {
        try {
            if (plan.outputForecast() != null) {
                plan.outputForecast().validate(plan.source().rows());
                if (!plan.outputForecast().groupWeights().isEmpty()) {
                    require(plan.outputForecast().groupWeights().size() == plan.outputForecast().windows().stream().filter(w -> "weighted-production-row-group".equals(w.kind())).count(), "forecast window/weight mismatch");
                    require(plan.outputForecast().groupWeights().stream().mapToDouble(Double::doubleValue).sum() == plan.source().rows() / plan.selected().layout().rowGroupRows(), "forecast weights do not cover output groups");
                }
            }
            require(plan.schemaVersion() == ParquetPlan.VERSION && (ParquetPlan.MODEL.equals(plan.modelVersion())
                    || "row-group-probes-v2".equals(plan.modelVersion())), "invalid plan version");
            require(plan.source().rows() > 0 && plan.source().bytes() > 0 && plan.source().sha256().matches("[0-9a-f]{64}"), "invalid source");
            java.util.Objects.requireNonNull(plan.source().path());
            var names = new HashSet<String>();
            for (var field : plan.schema()) {
                require(names.add(java.util.Objects.requireNonNull(field.name())), "duplicate field");
                field.type().columnType();
            }
            require(!names.isEmpty() && plan.versions().get("parquet") != null, "invalid schema/versions");
            var settings = plan.settings();
            require(settings.maxSampleBytes() > 0 && settings.maxGroupProbes() > 0 && settings.maxMillis() > 0
                    && !settings.codecs().isEmpty() && new HashSet<>(settings.codecs()).size() == settings.codecs().size(), "invalid settings");
            for (var codec : settings.codecs()) require(codec.codec() != null && codec.level() >= -1, "invalid codec settings");
            var baseline = new ParquetCandidate(org.apache.parquet.column.Encoding.PLAIN,
                    org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED, -1);
            require(settings.codecs().contains(new CodecSpec(baseline.codec(), -1)), "missing baseline codec");
            validateSampling(plan);
            var ids = new HashSet<String>();
            long declared = 0, evaluated = 0, alternatives = 0, failures = 0;
            boolean allLayouts = true;
            for (var layout : plan.layouts()) {
                require(ids.add(layout.id()) && layout.id().equals(layout.layout().id()), "invalid layout identity");
                for (var field : plan.schema()) declared = Math.addExact(declared,
                        (long) MatrixRunner.parquetEncodings(field.type().columnType()).size() * settings.codecs().size());
                if ("unavailable".equals(layout.status())) {
                    require(layout.reason() != null && !layout.reason().isEmpty() && layout.columns().isEmpty()
                            && layout.predicted() == null && layout.baseline() == null
                            && layout.validation() == null && layout.baselineValidation() == null, "invalid unavailable layout");
                    allLayouts = false;
                    continue;
                }
                require("ok".equals(layout.status()) && layout.reason() != null && layout.columns().size() == plan.schema().size(), "invalid layout status/schema");
                validateEstimate(layout.predicted(), plan.source().rows(), layout.layout());
                validateEstimate(layout.baseline(), plan.source().rows(), layout.layout());
                validateVerification(layout.validation(), layout.predicted(), plan);
                validateVerification(layout.baselineValidation(), layout.baseline(), plan);
                for (int c = 0; c < layout.columns().size(); c++) {
                    var column = layout.columns().get(c); var field = plan.schema().get(c);
                    require(field.name().equals(column.name()), "column order mismatch");
                    var expected = new HashSet<ParquetCandidate>();
                    for (var encoding : MatrixRunner.parquetEncodings(field.type().columnType())) for (var codec : settings.codecs()) {
                        expected.add(new ParquetCandidate(encoding, codec.codec(), codec.level()));
                    }
                    var seen = new HashSet<ParquetCandidate>();
                    boolean selected = false, baselineFound = false;
                    for (var candidate : column.alternatives()) {
                        require(expected.contains(candidate.candidate()) && seen.add(candidate.candidate()) && candidate.reason() != null, "invalid/duplicate candidate");
                        if ("ok".equals(candidate.status())) {
                            var e = candidate.estimate();
                            require(e != null && e.dataBytes() >= 0 && e.indexBytes() >= 0 && e.metadataBytes() >= 0
                                    && Math.addExact(e.dataBytes(), Math.addExact(e.indexBytes(), e.metadataBytes())) == e.score()
                                    && Double.isFinite(e.dispersion()) && e.dispersion() >= 0 && e.rowGroupProbes() > 0
                                    && candidate.fileBytesWithChoice() != null && candidate.fileBytesWithChoice() >= 12, "invalid candidate estimate");
                            selected |= candidate.candidate().equals(column.selected());
                            baselineFound |= candidate.candidate().equals(baseline);
                            evaluated++;
                            if (!candidate.candidate().equals(baseline)) alternatives++;
                        } else {
                            require(candidate.estimate() == null && candidate.fileBytesWithChoice() == null, "failed/skipped candidate has estimate");
                            if ("unavailable-or-failed".equals(candidate.status())) { evaluated++; alternatives++; failures++; }
                            else require("not-evaluated".equals(candidate.status()), "invalid candidate status");
                        }
                    }
                    require(seen.equals(expected) && selected && baselineFound, "incomplete candidate list/unmeasured selected choice");
                }
            }
            require(!ids.isEmpty() && "ok".equals(plan.selected().status()), "missing selected layout");
            var search = plan.search();
            require(search.maxAlternativeEvaluations() >= 0 && alternatives <= search.maxAlternativeEvaluations()
                    && search.attemptedAlternatives() == alternatives && search.declaredColumnCandidates() == declared
                    && search.evaluatedColumnCandidates() == evaluated && search.elapsedMillis() >= 0 && search.probeWrites() > 0
                    && !search.fullConfigurationSearchComplete(), "inconsistent search counters");
            boolean complete = allLayouts && evaluated == declared && failures == 0;
            require(search.columnSearchComplete() == complete && search.stopReasons().isEmpty() == complete, "inconsistent search completeness");
        } catch (RuntimeException e) { throw new IOException("invalid Parquet plan: " + e.getMessage(), e); }
    }

    private static void validateSampling(ParquetPlan plan) {
        var sampling = plan.sampling();
        require(sampling.sampledRows() > 0 && sampling.sampledRows() <= sampling.maxRows()
                && sampling.sampledRows() <= plan.source().rows() && sampling.requestedWindows() > 0
                && !sampling.windows().isEmpty() && sampling.windows().size() <= sampling.requestedWindows(), "invalid sampling scope");
        long sampled = 0, end = 0;
        boolean contiguous = true;
        for (var window : sampling.windows()) {
            require(window.sampleStart() == sampled && window.rows() > 0 && window.kind() != null, "invalid sample interval");
            if (window.sourceRowStart() >= 0) {
                require(window.sourceRowStart() >= end && window.sourceRowStart() <= plan.source().rows() - window.rows(), "overlapping/out-of-range source interval");
                contiguous &= window.sourceRowStart() == end;
                end = window.sourceRowStart() + window.rows();
            } else contiguous = false;
            sampled += window.rows();
        }
        require(sampled == sampling.sampledRows(), "sample intervals do not cover sampled rows");
        require(sampling.completeInput() == (contiguous && end == plan.source().rows() && sampled == plan.source().rows()), "inconsistent complete input claim");
    }

    private static void validateEstimate(ParquetPlan.FileEstimate e, long rows, ParquetLayout layout) {
        require(e.rows() == rows && e.rowGroups() == (rows - 1) / layout.rowGroupRows() + 1
                && e.framingBytes() == 12 && e.dataBytes() >= 0 && e.indexBytes() >= 0 && e.footerBytes() >= 0
                && Math.addExact(12, Math.addExact(e.dataBytes(), Math.addExact(e.indexBytes(), e.footerBytes()))) == e.totalBytes(), "invalid prediction components");
    }

    private static void validateVerification(ParquetPlan.Validation v, ParquetPlan.FileEstimate e, ParquetPlan plan) {
        require(v.verified() && v.actualBytes() >= 12 && v.predictedBytes() >= 12, "unverified layout");
        if (plan.sampling().completeInput()) {
            require("full-input".equals(v.scope()) && v.rows() == plan.source().rows() && v.predictedBytes() == e.totalBytes(), "invalid full verification scope");
        } else {
            require("first-contiguous-sample-window".equals(v.scope()) && v.rows() == plan.sampling().windows().get(0).rows(), "invalid partial verification scope");
        }
        double error = Math.abs((double) v.predictedBytes() - v.actualBytes()) / v.actualBytes();
        require(Double.isFinite(v.relativeError()) && Math.abs(error - v.relativeError()) <= 1e-12 * (1 + error), "inconsistent verification error");
    }
}
