package org.graphtreeheap.orcleader.plan;

import java.io.IOException;
import java.util.List;

/** Forecast for the production schema/metadata policy; retained separately from normalized oracle evidence. */
public record OutputForecast(String status, String scope, long rows, long dataBytes, long indexBytes,
                             long footerBytes, long framingBytes, long totalBytes, long normalizedBytes,
                             String outputSchema, List<String> warnings, List<org.graphtreeheap.orcleader.table.SampleWindow> windows, List<Double> groupWeights) {
    public OutputForecast(String status, String scope, long rows, long dataBytes, long indexBytes, long footerBytes, long framingBytes,
                          long totalBytes, long normalizedBytes, String outputSchema, List<String> warnings) {
        this(status, scope, rows, dataBytes, indexBytes, footerBytes, framingBytes, totalBytes, normalizedBytes, outputSchema, warnings, List.of(), List.of());
    }
    public OutputForecast { groupWeights = groupWeights == null ? List.of() : List.copyOf(groupWeights); windows = windows == null ? List.of() : List.copyOf(windows); warnings = List.copyOf(warnings); }
    public boolean available() { return "ok".equals(status); }
    public void validate(long expectedRows) throws IOException {
        if (rows != expectedRows || scope == null || outputSchema == null || normalizedBytes < 1
                || (!available() && !"unavailable".equals(status))) throw new IOException("invalid output forecast");
        for (var window : windows) if (window.rows() < 1 || window.sourceRowStart() < 0 || window.sourceRowStart() > rows - window.rows()) throw new IOException("invalid forecast window");
        if (groupWeights.stream().anyMatch(w -> !Double.isFinite(w) || w <= 0)) throw new IOException("invalid forecast weights");
        if (available() && (dataBytes < 0 || indexBytes < 0 || footerBytes < 0 || framingBytes < 0 || totalBytes < 1
                || Math.addExact(Math.addExact(dataBytes, indexBytes), Math.addExact(footerBytes, framingBytes)) != totalBytes)) {
            throw new IOException("invalid output forecast byte accounting");
        }
        if (!available() && (totalBytes != 0 || warnings.isEmpty())) throw new IOException("invalid unavailable output forecast");
    }
}
