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
    public static final String MODEL = "orc-stripe-probes-v2";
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
    public record Evidence(String scope, String outputSchema, List<Region> regions, int calibrationRowBudget, int calibrationRows) {
        public Evidence(String scope, String outputSchema, List<Region> regions) { this(scope, outputSchema, regions, 0, 0); }
        public Evidence { regions = List.copyOf(regions); }
    }
    public record Stripe(long rows, long dataBytes, long indexBytes, long footerBytes, boolean natural) { }
    public record Probe(int region, long sourceStart, int rows, long dataBytes, long indexBytes, long stripeFooterBytes,
                        long tailBytes, List<Stripe> stripes, double tailBytesPerStripe) {
        public Probe { stripes = List.copyOf(stripes); }
    }
    public record Estimate(long dataBytes, long indexBytes, long stripeFooterBytes, long tailBytes, long framingBytes, long stripes) {
        public long totalBytes() { return Math.addExact(Math.addExact(dataBytes, indexBytes), Math.addExact(Math.addExact(stripeFooterBytes, tailBytes), framingBytes)); }
    }
    public Trial selected() { return trials.get(selectedTrial); }
    /** Source/schema adapter for the established, strict conversion admission rules. */
    public ParquetPlan sourceContract() {
        return new ParquetPlan(ParquetPlan.VERSION, ParquetPlan.MODEL, source, schema, versions, null, sampling,
                fullScan, null, List.of(), null, null);
    }
}
