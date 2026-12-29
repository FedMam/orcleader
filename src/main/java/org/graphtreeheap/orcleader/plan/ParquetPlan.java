package org.graphtreeheap.orcleader.plan;

import org.graphtreeheap.orcleader.corpus.CsvOptions;
import org.graphtreeheap.orcleader.bench.CodecSpec;
import org.graphtreeheap.orcleader.bench.ParquetCandidate;
import org.graphtreeheap.orcleader.table.ColumnType;
import org.graphtreeheap.orcleader.table.SampleWindow;
import java.util.List;
import java.util.Map;

/** Versioned settings and evidence; no transient encoder objects are persisted. */
public record ParquetPlan(int schemaVersion, String modelVersion, Source source, List<Field> schema,
                          Map<String, String> versions, Settings settings, Sampling sampling, List<Cardinality> fullScan,
                          Search search, List<LayoutResult> layouts, String selectedLayoutId,
                          Comparison oracleComparison, OutputForecast outputForecast) {
    public ParquetPlan(int schemaVersion, String modelVersion, Source source, List<Field> schema,
                       Map<String, String> versions, Settings settings, Sampling sampling, List<Cardinality> fullScan,
                       Search search, List<LayoutResult> layouts, String selectedLayoutId, Comparison oracleComparison) {
        this(schemaVersion, modelVersion, source, schema, versions, settings, sampling, fullScan, search, layouts,
                selectedLayoutId, oracleComparison, null);
    }
    public static final int VERSION = 1;
    public static final String MODEL = "row-group-probes-v3";
    public ParquetPlan {
        schema = List.copyOf(schema); versions = Map.copyOf(versions);
        fullScan = List.copyOf(fullScan); layouts = List.copyOf(layouts);
    }
    public record Settings(long maxSampleBytes, int maxGroupProbes, long maxMillis, boolean fullScan,
                           List<CodecSpec> codecs) {
        public Settings { codecs = List.copyOf(codecs); }
    }
    public record Source(String path, String sha256, long bytes, long rows, String rawSchema, CsvOptions csvOptions) { }
    public record ValueType(ColumnType.Kind kind, int precision, int scale) {
        public static ValueType of(ColumnType type) { return new ValueType(type.kind(), type.precision(), type.scale()); }
        public ColumnType columnType() { return new ColumnType(kind, precision, scale); }
    }
    public record Field(String name, ValueType type) { }
    public record Sampling(int maxRows, int requestedWindows, int sampledRows, boolean completeInput,
                           List<SampleWindow> windows) {
        public Sampling { windows = List.copyOf(windows); }
    }
    public record Cardinality(String name, long rows, long nulls, long distinct, boolean exact, String scope) { }
    public record Search(int maxAlternativeEvaluations, int attemptedAlternatives, long declaredColumnCandidates,
                         long evaluatedColumnCandidates, boolean columnSearchComplete,
                         boolean fullConfigurationSearchComplete, long elapsedMillis, long probeWrites,
                         List<String> stopReasons) {
        public Search { stopReasons = List.copyOf(stopReasons); }
    }
    public record FileEstimate(long rows, long rowGroups, long dataBytes, long indexBytes,
                               long footerBytes, long framingBytes, long totalBytes) { }
    public record ColumnEstimate(long dataBytes, long indexBytes, long metadataBytes, long score,
                                 double dispersion, List<String> actualEncodings, boolean dictionaryFallback,
                                 int rowGroupProbes) {
        public ColumnEstimate { actualEncodings = List.copyOf(actualEncodings); }
    }
    public record Alternative(ParquetCandidate candidate, String status, String reason, ColumnEstimate estimate, Long fileBytesWithChoice) { }
    public record ColumnPlan(String name, ParquetCandidate selected, List<Alternative> alternatives) {
        public ColumnPlan { alternatives = List.copyOf(alternatives); }
    }
    public record Validation(String scope, int rows, long predictedBytes, long actualBytes,
                             double relativeError, boolean verified) { }
    public record LayoutResult(String id, ParquetLayout layout, String status, String reason,
                               List<ColumnPlan> columns, FileEstimate predicted, FileEstimate baseline,
                               Validation validation, Validation baselineValidation, List<String> warnings) {
        public LayoutResult { columns = List.copyOf(columns); warnings = List.copyOf(warnings); }
    }
    public record Comparison(String status, Long oracleBytes, Long selectedActualBytes,
                             Double predictionRelativeError, Double regret, boolean oracleComplete) { }

    public LayoutResult selected() {
        return layouts.stream().filter(l -> l.id().equals(selectedLayoutId)).findFirst().orElseThrow();
    }

    @com.fasterxml.jackson.annotation.JsonProperty(value = "applicability", access = com.fasterxml.jackson.annotation.JsonProperty.Access.READ_ONLY)
    public PlanApplicability applicability() {
        return PlanApplicability.of(outputForecast == null ? null : outputForecast.available(),
                outputForecast == null || outputForecast.available() ? List.of() : outputForecast.warnings());
    }

    @com.fasterxml.jackson.annotation.JsonProperty(value = "sourceComparison", access = com.fasterxml.jackson.annotation.JsonProperty.Access.READ_ONLY)
    public SourceComparison sourceComparison() {
        return SourceComparison.of(source, "parquet", outputForecast != null && outputForecast.available() ? outputForecast.totalBytes() : selected().predicted().totalBytes(),
                outputForecast == null || !outputForecast.available() || outputForecast.checks().isEmpty() && !sampling.completeInput() && !outputForecast.completeInputMeasured()
                        || outputForecast.checks().stream().anyMatch(c -> c.relativeError() > .20));
    }
}
