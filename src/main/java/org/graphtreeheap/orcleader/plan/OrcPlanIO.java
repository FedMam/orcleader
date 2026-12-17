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
            require(p.schemaVersion() == 1 && "orc".equals(p.format()) && OrcPlan.MODEL.equals(p.modelVersion()), "invalid ORC plan version");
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
            require(!p.candidateSpace().isEmpty() && new HashSet<>(p.candidateSpace()).size() == p.candidateSpace().size(), "invalid candidate space");
            require(p.trials().size() <= p.maxCandidates() + 1L && p.selectedTrial() >= 0 && p.selectedTrial() < p.trials().size(), "invalid search");
            var measured = new HashSet<OrcConfiguration>(); boolean all = true;
            for (var t : p.trials()) {
                require(p.candidateSpace().contains(t.configuration()) && measured.add(t.configuration()), "duplicate/foreign candidate");
                if ("ok".equals(t.status())) {
                    require(t.reason() != null && t.probeRows() == s.sampledRows() && t.predictedBytes() > 0 && t.probeBytes() > 0
                            && t.probeStripes() > 0 && t.actualEncodings().size() == names.size(), "invalid measured trial");
                    var estimate = t.estimate();
                    require(estimate.dataBytes() >= 0 && estimate.indexBytes() >= 0 && estimate.stripeFooterBytes() >= 0
                            && estimate.tailBytes() > 0 && estimate.framingBytes() == 3 && estimate.stripes() > 0
                            && estimate.totalBytes() == t.predictedBytes(), "invalid byte accounting");
                    if (s.completeInput()) require(t.predictedBytes() == t.probeBytes(), "full-input prediction mismatch");
                } else { require("unavailable".equals(t.status()) && t.reason() != null && !t.reason().isEmpty()
                        && t.predictedBytes() == 0 && t.probeBytes() == 0 && t.probeRows() == 0 && t.probeStripes() == 0
                        && t.estimate() == null && t.actualEncodings().isEmpty(), "invalid unavailable trial"); all = false; }
            }
            require(measured.contains(p.candidateSpace().get(0)) && p.candidateSpace().get(0).equals(p.candidateSpace().get(0).baseline()), "missing mandatory baseline");
            require(p.searchComplete() == (all && measured.size() == p.candidateSpace().size()), "false search completion");
            require("ok".equals(p.trials().get(0).status()), "mandatory baseline is unavailable");
            require("ok".equals(p.selected().status()), "selected unavailable candidate");
            long minimum = p.trials().stream().filter(t -> "ok".equals(t.status())).mapToLong(OrcPlan.Trial::predictedBytes).min().orElseThrow();
            require(p.selected().predictedBytes() == minimum, "selected candidate is not the measured minimum");
        } catch (RuntimeException e) { throw new IOException("invalid ORC plan: " + e.getMessage(), e); }
    }
    public static String explain(OrcPlan p) {
        return "ORC: one file-wide configuration\n" + p.selected().configuration().label() + "\n"
                + "predicted full file: " + p.selected().predictedBytes() + " bytes; probe rows: " + p.sampling().sampledRows()
                + "/" + p.source().rows() + "; scope: " + (p.sampling().completeInput() ? "full-input" : "separate contiguous source windows") + "\n"
                + "measured candidates: " + p.trials().size() + "/" + p.candidateSpace().size() + "; search complete: " + p.searchComplete() + "\n"
                + "predicted components: " + p.selected().estimate() + "\n"
                + "actual probe encodings: " + p.selected().actualEncodings() + "\n"
                + String.join("\n", p.warnings()) + "\n";
    }
}
