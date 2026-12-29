package org.graphtreeheap.orcleader.plan;

import java.util.Locale;

/** A deterministic explanation is also available after loading the saved JSON. */
public final class PlanExplanation {
    private PlanExplanation() { }
    public static String render(ParquetPlan plan) {
        var choice = plan.selected();
        StringBuilder text = new StringBuilder("Parquet plan v" + plan.schemaVersion() + " (" + plan.modelVersion() + ")\n");
        text.append("applicability: ").append(plan.applicability().status()).append('\n');
        text.append("compressed source comparison: ").append(plan.sourceComparison()).append('\n');
        text.append("source: ").append(plan.source().path()).append('\n');
        text.append("source rows: ").append(plan.source().rows()).append("; sampled rows: ").append(plan.sampling().sampledRows())
                .append("; complete input sampled: ").append(plan.sampling().completeInput()).append('\n');
        text.append("selected layout: ").append(choice.id()).append('\n');
        for (var column : choice.columns()) {
            text.append("  ").append(column.name()).append(": ").append(column.selected()).append('\n');
            for (var candidate : column.alternatives()) {
                text.append("    ").append(candidate.candidate()).append(": ").append(candidate.status());
                if (candidate.fileBytesWithChoice() != null) text.append("; conditional full-file forecast ")
                        .append(candidate.fileBytesWithChoice()).append(" bytes");
                if (!candidate.reason().isEmpty()) text.append("; ").append(candidate.reason());
                text.append('\n');
            }
        }
        text.append("selection rule: smallest conditional full-file forecast per column; ties retain the earlier candidate\n");
        text.append("layout finalists (normalized evidence; production forecasts rerank each finalist and its fixed baseline when available):\n");
        for (var layout : plan.layouts()) {
            text.append("  ").append(layout.id()).append(": ").append(layout.status());
            if (layout.predicted() != null) text.append("; forecast ").append(layout.predicted().totalBytes())
                    .append(" bytes; verification ").append(layout.validation().actualBytes()).append(" bytes (")
                    .append(layout.validation().scope()).append(')');
            if (!layout.reason().isEmpty()) text.append("; ").append(layout.reason());
            text.append('\n');
        }
        var p = choice.predicted();
        text.append("predicted full file: ").append(p.totalBytes()).append(" bytes (data ").append(p.dataBytes())
                .append(", indexes ").append(p.indexBytes()).append(", footer ").append(p.footerBytes()).append(", framing ").append(p.framingBytes()).append(")\n");
        text.append("fixed PLAIN/UNCOMPRESSED baseline at this layout: ").append(choice.baseline().totalBytes()).append(" predicted bytes\n");
        text.append(String.format(Locale.ROOT, "predicted saving vs baseline: %.2f%%%n", 100.0 * (choice.baseline().totalBytes() - p.totalBytes()) / choice.baseline().totalBytes()));
        var validation = choice.validation();
        text.append("verification: ").append(validation.scope()).append(", ").append(validation.rows()).append(" rows, ")
                .append(validation.actualBytes()).append(" actual bytes; forecast error for this scope: ")
                .append(String.format(Locale.ROOT, "%.2f%%%n", validation.relativeError() * 100));
        text.append("column candidates evaluated: ").append(plan.search().evaluatedColumnCandidates()).append('/')
                .append(plan.search().declaredColumnCandidates()).append("; column search complete: ").append(plan.search().columnSearchComplete()).append('\n');
        text.append("search method: greedy columns at fixed layout; full combination search performed: false\n");
        text.append("uncertainty interval: not calibrated\n");
        for (String warning : choice.warnings()) text.append("warning: ").append(warning).append('\n');
        if (plan.oracleComparison() != null) {
            var oracle = plan.oracleComparison();
            text.append("oracle comparison: ").append(oracle.status()).append('\n');
            if (oracle.selectedActualBytes() != null) text.append("  selected actual bytes: ").append(oracle.selectedActualBytes())
                    .append("; oracle minimum: ").append(oracle.oracleBytes()).append("; regret: ").append(oracle.regret()).append('\n');
        }
        if (plan.outputForecast() != null) text.append("output forecast: ").append(plan.outputForecast().status()).append("; ").append(plan.outputForecast().totalBytes()).append(" bytes; ").append(plan.outputForecast().scope()).append("\n");
        if (plan.outputForecast() != null) text.append("independent checks: ").append(plan.outputForecast().checks().size()).append("; maximum local rate error: ")
                .append(plan.outputForecast().checks().stream().mapToDouble(ForecastCheck::relativeError).max().orElse(0)).append("; not a confidence interval\n");
        return text.toString();
    }
}
