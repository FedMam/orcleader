package org.graphtreeheap.orcleader.convert;

import java.util.*;

/** Data verification and forecast accuracy are separate results. */
public record ConversionReport(String sourceSha256, String planSha256, String outputSha256, long rows,
                               long sourceBytes, long fileBytes, long baselineBytes, long predictedBytes,
                               long rowGroups, long dataBytes, long indexBytes, long footerBytes,
                               List<List<String>> actualEncodings, List<String> columnSha256, String outputSchema, Map<String, Object> plannedSettings) {
    public Map<String, Object> toMap() {
        var report = new LinkedHashMap<String, Object>();
        report.put("schemaVersion", 1); report.put("status", "verified"); report.put("measurementScope", "full-input");
        report.put("sourceSha256", sourceSha256); report.put("planSha256", planSha256); report.put("outputSha256", outputSha256);
        report.put("rows", rows); report.put("sourceBytes", sourceBytes); report.put("fileBytes", fileBytes);
        report.put("baselineBytes", baselineBytes); report.put("baseline", "PLAIN/UNCOMPRESSED at the same layout/schema/metadata policy");
        report.put("savedVsBaselineBytes", baselineBytes - fileBytes); report.put("reducedVsBaseline", fileBytes < baselineBytes);
        report.put("savedVsSourceBytes", sourceBytes - fileBytes); report.put("predictedBytes", predictedBytes);
        report.put("predictionRelativeError", Math.abs((double) predictedBytes - fileBytes) / fileBytes);
        report.put("predictionScope", "stage-3 normalized schema; preserved schema and source metadata may add overhead");
        report.put("plannedSettings", plannedSettings); report.put("framingBytes", 12);
        report.put("rowGroups", rowGroups); report.put("dataBytes", dataBytes); report.put("indexBytes", indexBytes); report.put("footerBytes", footerBytes);
        report.put("actualDataEncodings", actualEncodings); report.put("columnSha256", columnSha256); report.put("outputSchema", outputSchema);
        report.put("verification", "full decoded SHA-256 per column, nulls and row order; raw float bits; exact schema/metadata; codec, data encodings and row groups");
        report.put("writerSettings", "page/dictionary targets and levels are bound by the conversion receipt; page sizes are soft targets");
        return report;
    }
    public String summary() {
        return "verified full input: " + rows + " rows, " + fileBytes + " bytes\n"
                + "baseline PLAIN/UNCOMPRESSED: " + baselineBytes + " bytes; saved: " + (baselineBytes - fileBytes) + " bytes\n"
                + (fileBytes < baselineBytes ? "output is smaller than baseline\n" : "output did not reduce size against baseline\n")
                + "source: " + sourceBytes + " bytes; saved vs source: " + (sourceBytes - fileBytes) + " bytes; predicted: " + predictedBytes + " bytes; size error: "
                + String.format(Locale.ROOT, "%.2f%%%n", Math.abs((double) predictedBytes - fileBytes) / fileBytes * 100)
                + "prediction uses the stage-3 normalized schema; output preserves source schema/metadata\n";
    }
}
