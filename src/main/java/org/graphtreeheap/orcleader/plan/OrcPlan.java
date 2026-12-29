package org.graphtreeheap.orcleader.plan;

import java.util.*;

/** File-wide candidates and empirical evidence. Never contains per-column codec choices. */
public record OrcPlan(int schemaVersion, String format, String modelVersion, ParquetPlan.Source source,
                      List<ParquetPlan.Field> schema, Map<String, String> versions, ParquetPlan.Sampling sampling,
                      List<ParquetPlan.Cardinality> fullScan, long maxSampleBytes, long maxMillis, int maxCandidates,
                      List<OrcConfiguration> candidateSpace, List<Trial> trials, int selectedTrial,
                      boolean searchComplete, long elapsedMillis, List<String> warnings, Evidence evidence) {
    public OrcPlan(int schemaVersion, String format, String modelVersion, ParquetPlan.Source source,
                   List<ParquetPlan.Field> schema, Map<String, String> versions, ParquetPlan.Sampling sampling,
                   List<ParquetPlan.Cardinality> fullScan, long maxSampleBytes, long maxMillis, int maxCandidates,
                   List<OrcConfiguration> candidateSpace, List<Trial> trials, int selectedTrial,
                   boolean searchComplete, long elapsedMillis, List<String> warnings) {
        this(schemaVersion, format, modelVersion, source, schema, versions, sampling, fullScan, maxSampleBytes, maxMillis,
                maxCandidates, candidateSpace, trials, selectedTrial, searchComplete, elapsedMillis, warnings, null);
    }
    public static final String MODEL = "orc-stripe-probes-v3";
    public OrcPlan {
        schema = List.copyOf(schema); versions = Map.copyOf(versions); fullScan = List.copyOf(fullScan);
        candidateSpace = List.copyOf(candidateSpace); trials = List.copyOf(trials); warnings = List.copyOf(warnings);
    }
    public record Trial(OrcConfiguration configuration, String status, String reason, long predictedBytes,
                        long probeBytes, long probeRows, long probeStripes, Estimate estimate, List<List<String>> actualEncodings, List<Probe> probes) {
        public Trial(OrcConfiguration configuration, String status, String reason, long predictedBytes, long probeBytes, long probeRows, long probeStripes, Estimate estimate, List<List<String>> actualEncodings) {
            this(configuration, status, reason, predictedBytes, probeBytes, probeRows, probeStripes, estimate, actualEncodings, List.of());
        }
        public Trial { probes = probes == null ? List.of() : List.copyOf(probes); actualEncodings = actualEncodings.stream().map(List::copyOf).toList(); }
    }
    public record Region(long start, long rows) { }
    public record Evidence(String scope, String outputSchema, List<Region> regions, int calibrationRowBudget, int calibrationRows, List<ForecastCheck> checks, long maxRowBytes) {
        public Evidence(String scope, String outputSchema, List<Region> regions, int calibrationRowBudget, int calibrationRows, List<ForecastCheck> checks) {
            this(scope, outputSchema, regions, calibrationRowBudget, calibrationRows, checks, 0);
        }
        public Evidence(String scope, String outputSchema, List<Region> regions, int calibrationRowBudget, int calibrationRows) {
            this(scope, outputSchema, regions, calibrationRowBudget, calibrationRows, List.of());
        }
        public Evidence(String scope, String outputSchema, List<Region> regions) { this(scope, outputSchema, regions, 0, 0); }
        public Evidence { regions = List.copyOf(regions); checks = checks == null ? List.of() : List.copyOf(checks); }
    }
    public record Stripe(long rows, long dataBytes, long indexBytes, long footerBytes, boolean natural) { }
    public record Probe(int region, long sourceStart, int rows, long dataBytes, long indexBytes, long stripeFooterBytes,
                        long tailBytes, List<Stripe> stripes, double tailBytesPerStripe) {
        public Probe { stripes = List.copyOf(stripes); }
    }
    public record Estimate(long dataBytes, long indexBytes, long stripeFooterBytes, long tailBytes, long framingBytes, long stripes) {
        public long totalBytes() { return Math.addExact(Math.addExact(dataBytes, indexBytes), Math.addExact(Math.addExact(stripeFooterBytes, tailBytes), framingBytes)); }
    }
    /** Half of a 64 MiB payload allowance leaves room for native batch boundary overshoot. */
    public static long stripeRowCap(long maxRowBytes) {
        if (maxRowBytes < 1) throw new IllegalArgumentException("missing full-source maximum row payload");
        return Math.max(1, (64L << 20) / maxRowBytes / 2);
    }
    @com.fasterxml.jackson.annotation.JsonProperty(value = "stripeRowCap", access = com.fasterxml.jackson.annotation.JsonProperty.Access.READ_ONLY)
    public long stripeRowCap() {
        return MODEL.equals(modelVersion) ? stripeRowCap(evidence.maxRowBytes()) : Long.MAX_VALUE;
    }
    public Trial selected() { return trials.get(selectedTrial); }

    @com.fasterxml.jackson.annotation.JsonProperty(value = "applicability", access = com.fasterxml.jackson.annotation.JsonProperty.Access.READ_ONLY)
    public PlanApplicability applicability() {
        return PlanApplicability.of(evidence == null ? null : "output-schema-and-metadata-v1".equals(evidence.scope()),
                evidence == null || "output-schema-and-metadata-v1".equals(evidence.scope()) ? List.of() : warnings);
    }

    @com.fasterxml.jackson.annotation.JsonProperty(value = "sourceComparison", access = com.fasterxml.jackson.annotation.JsonProperty.Access.READ_ONLY)
    public SourceComparison sourceComparison() {
        return SourceComparison.of(source, "orc", selected().predictedBytes(), evidence == null
                || !"output-schema-and-metadata-v1".equals(evidence.scope()) || evidence.checks().isEmpty() && !sampling.completeInput()
                || OrcCandidateRanking.coverage(selected(), evidence.regions().size(), sampling.completeInput()) < evidence.regions().size()
                || evidence.checks().stream().anyMatch(c -> c.relativeError() > .20));
    }

    @com.fasterxml.jackson.annotation.JsonProperty(value = "selectionPolicy", access = com.fasterxml.jackson.annotation.JsonProperty.Access.READ_ONLY)
    public String selectionPolicy() { return MODEL.equals(modelVersion) ? "conservative-prefix-growth-score" : "minimum-predicted-size"; }

    @com.fasterxml.jackson.annotation.JsonProperty(value = "selectionScores", access = com.fasterxml.jackson.annotation.JsonProperty.Access.READ_ONLY)
    public List<Long> selectionScores() {
        return trials.stream().map(t -> !"ok".equals(t.status()) ? null : MODEL.equals(modelVersion)
                ? OrcCandidateRanking.score(t, evidence.regions(), sampling.completeInput()) : t.predictedBytes()).toList();
    }

    @com.fasterxml.jackson.annotation.JsonProperty(value = "stripeCoverage", access = com.fasterxml.jackson.annotation.JsonProperty.Access.READ_ONLY)
    public Map<String, Integer> stripeCoverage() {
        return evidence == null ? Map.of() : Map.of("observedRegions", OrcCandidateRanking.coverage(selected(), evidence.regions().size(), sampling.completeInput()),
                "totalRegions", evidence.regions().size());
    }
}
