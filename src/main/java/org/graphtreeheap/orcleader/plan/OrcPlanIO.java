package org.graphtreeheap.orcleader.plan;

import org.graphtreeheap.orcleader.report.ReportFiles;
import java.io.IOException;
import java.nio.file.Path;
import java.util.*;

public final class OrcPlanIO {
    private OrcPlanIO() { }
    public static boolean isOrc(Path path) throws IOException { return "orc".equals(PlanIO.readJson(path).path("format").asText()); }
    public static void write(OrcPlan plan, Path path) throws IOException {
        validate(plan);
        String encoded = PlanIO.json().writerWithDefaultPrettyPrinter().writeValueAsString(plan) + "\n";
        if (encoded.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 16 << 20) throw new IOException("plan exceeds JSON size limit");
        ReportFiles.write(Path.of(plan.source().path()), path, encoded);
    }
    public static OrcPlan read(Path path) throws IOException {
        var root = PlanIO.readJson(path);
        if (!root.path("schemaVersion").isIntegralNumber() || root.path("schemaVersion").intValue() != 1) throw new IOException("unsupported ORC schemaVersion");
        OrcPlan plan = PlanIO.json().treeToValue(root, OrcPlan.class); validate(plan); return plan;
    }
    private static void require(boolean value, String message) { if (!value) throw new IllegalArgumentException(message); }
    static void validate(OrcPlan p) throws IOException {
        try {
            require(p.schemaVersion() == 1 && "orc".equals(p.format()) && (OrcPlan.MODEL.equals(p.modelVersion()) || "orc-stripe-probes-v2".equals(p.modelVersion()) || "orc-window-probes-v1".equals(p.modelVersion())), "invalid ORC plan version");
            require(p.source().rows() > 0 && p.source().bytes() > 0 && p.source().sha256().matches("[0-9a-f]{64}"), "invalid source");
            Path.of(p.source().path()); Objects.requireNonNull(p.source().rawSchema());
            var names = new HashSet<String>();
            for (var f : p.schema()) { require(!f.name().isEmpty() && names.add(f.name()), "invalid fields"); f.type().columnType(); }
            require(!names.isEmpty() && p.versions().containsKey("orc") && p.versions().containsKey("hadoop"), "missing schema/versions");
            require(p.maxSampleBytes() > 0 && p.maxMillis() > 0 && p.maxCandidates() >= 0 && p.elapsedMillis() >= 0, "invalid budget");
            var s = p.sampling(); long rows = 0, previousEnd = 0;
            require(s.maxRows() > 0 && s.requestedWindows() > 0 && s.sampledRows() > 0 && s.sampledRows() <= s.maxRows(), "invalid sampling");
            for (var w : s.windows()) {
                require(w.sampleStart() == rows && w.rows() > 0 && w.sourceRowStart() >= previousEnd
                        && w.sourceRowStart() <= p.source().rows() - w.rows(), "invalid windows");
                rows += w.rows(); previousEnd = w.sourceRowStart() + w.rows();
            }
            require(rows == s.sampledRows() && rows <= p.source().rows() && s.completeInput() == (rows == p.source().rows()), "sampling coverage mismatch");
            require(p.fullScan().isEmpty() || p.fullScan().size() == p.schema().size(), "invalid full-scan schema");
            for (int c = 0; c < p.fullScan().size(); c++) {
                var f = p.fullScan().get(c);
                require(f.name().equals(p.schema().get(c).name()) && f.rows() == p.source().rows() && f.nulls() >= 0
                        && f.nulls() <= f.rows() && f.distinct() >= 0 && (!f.exact() || f.distinct() <= f.rows() - f.nulls())
                        && "full-source".equals(f.scope()), "invalid full-scan evidence");
            }
            if (!"orc-window-probes-v1".equals(p.modelVersion())) {
                require(p.evidence() != null && p.evidence().scope() != null && p.evidence().outputSchema() != null, "missing output evidence");
                if (OrcPlan.MODEL.equals(p.modelVersion())) require(p.evidence().maxRowBytes() > 0, "missing maximum row payload");
                for (var check : p.evidence().checks()) check.validate(p.source().rows());
                long end = 0;
                for (var region : p.evidence().regions()) { require(region.start() == end && region.rows() > 0, "invalid strata"); end = Math.addExact(end, region.rows()); }
                require(end == p.source().rows(), "strata do not cover the source");
                require(p.evidence().calibrationRows() >= 0 && p.evidence().calibrationRows() <= p.evidence().calibrationRowBudget()
                        && p.evidence().calibrationRowBudget() <= s.maxRows(), "invalid calibration budget");
            }
            require(!p.candidateSpace().isEmpty() && new HashSet<>(p.candidateSpace()).size() == p.candidateSpace().size(), "invalid candidate space");
            require(p.trials().size() <= p.maxCandidates() + 1L && p.selectedTrial() >= 0 && p.selectedTrial() < p.trials().size(), "invalid search");
            var measured = new HashSet<OrcConfiguration>(); boolean all = true;
            for (var t : p.trials()) {
                require(p.candidateSpace().contains(t.configuration()) && measured.add(t.configuration()), "duplicate/foreign candidate");
                if ("ok".equals(t.status())) {
                    require(t.reason() != null && ("orc-window-probes-v1".equals(p.modelVersion()) ? t.probeRows() == s.sampledRows() : t.probeRows() > 0 && t.probeRows() <= s.sampledRows()) && t.predictedBytes() > 0 && t.probeBytes() > 0
                            && t.probeStripes() > 0 && t.actualEncodings().size() == names.size(), "invalid measured trial");
                    var estimate = t.estimate();
                    require(estimate.dataBytes() >= 0 && estimate.indexBytes() >= 0 && estimate.stripeFooterBytes() >= 0
                            && estimate.tailBytes() > 0 && estimate.framingBytes() == 3 && estimate.stripes() > 0
                            && estimate.totalBytes() == t.predictedBytes(), "invalid byte accounting");
                    if (!"orc-window-probes-v1".equals(p.modelVersion())) validateProbes(p, t);
                    if (s.completeInput()) require(t.predictedBytes() == t.probeBytes(), "full-input prediction mismatch");
                } else { require("unavailable".equals(t.status()) && t.reason() != null && !t.reason().isEmpty()
                        && t.predictedBytes() == 0 && t.probeBytes() == 0 && t.probeRows() == 0 && t.probeStripes() == 0
                        && t.estimate() == null && t.actualEncodings().isEmpty(), "invalid unavailable trial"); all = false; }
            }
            require(measured.contains(p.candidateSpace().get(0)) && p.candidateSpace().get(0).equals(p.candidateSpace().get(0).baseline()), "missing mandatory baseline");
            require(p.searchComplete() == (all && measured.size() == p.candidateSpace().size()), "false search completion");
            require("ok".equals(p.trials().get(0).status()), "mandatory baseline is unavailable");
            require("ok".equals(p.selected().status()), "selected unavailable candidate");
            if (OrcPlan.MODEL.equals(p.modelVersion())) {
                require(p.selectedTrial() == OrcCandidateRanking.select(p.trials(), p.evidence().regions(), p.sampling().completeInput()), "selected candidate violates conservative growth ranking");
            } else {
                long minimum = p.trials().stream().filter(t -> "ok".equals(t.status())).mapToLong(OrcPlan.Trial::predictedBytes).min().orElseThrow();
                require(p.selected().predictedBytes() == minimum, "selected candidate is not the measured minimum");
            }
        } catch (RuntimeException e) { throw new IOException("invalid ORC plan: " + e.getMessage(), e); }
    }
    private static void validateProbes(OrcPlan plan, OrcPlan.Trial trial) throws IOException {
        var regions = plan.evidence().regions(); long measuredRows = 0, measuredBytes = 0, measuredStripes = 0;
        for (int r = 0; r < regions.size(); r++) {
            int region = r; var parts = trial.probes().stream().filter(p -> p.region() == region).toList();
            require(!parts.isEmpty(), "missing region probes"); int previous = 0;
            for (var p : parts) {
                require(p.rows() > previous && p.sourceStart() >= regions.get(r).start()
                        && p.sourceStart() <= regions.get(r).start() + regions.get(r).rows() - p.rows(), "invalid probe interval");
                require(Double.isFinite(p.tailBytesPerStripe()) && p.tailBytesPerStripe() >= 0 && p.tailBytes() > 0, "invalid tail evidence");
                long rows = 0, data = 0, index = 0, footer = 0;
                for (var stripe : p.stripes()) {
                    require(stripe.rows() > 0 && stripe.dataBytes() >= 0 && stripe.indexBytes() >= 0 && stripe.footerBytes() > 0, "invalid stripe evidence");
                    rows = Math.addExact(rows, stripe.rows()); data = Math.addExact(data, stripe.dataBytes()); index = Math.addExact(index, stripe.indexBytes()); footer = Math.addExact(footer, stripe.footerBytes());
                }
                require(rows == p.rows() && data == p.dataBytes() && index == p.indexBytes() && footer == p.stripeFooterBytes(), "probe component mismatch"); previous = p.rows();
            }
            var last = parts.get(parts.size() - 1); measuredRows += last.rows(); measuredBytes = Math.addExact(measuredBytes,
                    Math.addExact(Math.addExact(last.dataBytes(), last.indexBytes()), Math.addExact(last.stripeFooterBytes(), last.tailBytes() + 3))); measuredStripes += last.stripes().size();
        }
        require(trial.probes().stream().allMatch(p -> p.region() >= -1 && p.region() < regions.size()), "foreign probe region");
        var calibration = trial.probes().stream().filter(p -> p.region() == -1).toList();
        require(calibration.size() <= 1, "duplicate calibration probe");
        for (var c : calibration) {
            require(!plan.sampling().completeInput() && c.rows() > 0 && c.rows() == plan.evidence().calibrationRows()
                    && c.sourceStart() >= 0 && c.sourceStart() <= plan.source().rows() - c.rows(), "invalid calibration interval");
            require(c.stripes().stream().mapToLong(OrcPlan.Stripe::rows).sum() == c.rows()
                    && c.stripes().stream().allMatch(s -> s.rows() > 0 && s.dataBytes() >= 0 && s.indexBytes() >= 0 && s.footerBytes() > 0)
                    && c.stripes().stream().mapToLong(OrcPlan.Stripe::dataBytes).sum() == c.dataBytes()
                    && c.stripes().stream().mapToLong(OrcPlan.Stripe::indexBytes).sum() == c.indexBytes()
                    && c.stripes().stream().mapToLong(OrcPlan.Stripe::footerBytes).sum() == c.stripeFooterBytes()
                    && c.tailBytes() > 0 && Double.isFinite(c.tailBytesPerStripe()) && c.tailBytesPerStripe() >= 0, "invalid calibration components");
        }
        require(measuredRows == trial.probeRows() && measuredBytes == trial.probeBytes() && measuredStripes == trial.probeStripes(), "probe totals mismatch");
        if (!plan.sampling().completeInput()) require(OrcStripeModel.estimate(trial.probes(), regions, plan.source().rows(), plan.stripeRowCap()).equals(trial.estimate()), "forecast differs from stripe evidence");
    }
    public static String explain(OrcPlan p) {
        return "ORC: one file-wide configuration\n" + p.selected().configuration().label() + "\n"
                + "applicability: " + p.applicability().status() + "\n"
                + "compressed source comparison: " + p.sourceComparison() + "\n"
                + "independent checks: " + (p.evidence() == null ? 0 : p.evidence().checks().size()) + "; not a confidence interval\n"
                + "predicted full file: " + p.selected().predictedBytes() + " bytes; probe rows: " + p.sampling().sampledRows()
                + "/" + p.source().rows() + "; scope: " + (p.sampling().completeInput() ? "full-input" : "separate contiguous source windows") + "\n"
                + "measured candidates: " + p.trials().size() + "/" + p.candidateSpace().size() + "; search complete: " + p.searchComplete() + "\n"
                + "predicted components: " + p.selected().estimate() + "\n"
                + "prediction scope: " + (p.evidence() == null ? "legacy normalized" : p.evidence().scope()) + "\n"
                + "calibration rows: " + (p.evidence() == null ? "legacy" : p.evidence().calibrationRows() + "/" + p.evidence().calibrationRowBudget()) + "\n"
                + "actual probe encodings: " + p.selected().actualEncodings() + "\n"
                + String.join("\n", p.warnings()) + "\n";
    }
}
