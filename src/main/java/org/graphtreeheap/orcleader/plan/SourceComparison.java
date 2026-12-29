package org.graphtreeheap.orcleader.plan;

import java.util.Locale;

/** The compressed input is the storage baseline; estimates are never a savings guarantee. */
public record SourceComparison(long sourceBytes, long predictedBytes, long predictedSavingBytes, String recommendation) {
    static SourceComparison of(ParquetPlan.Source source, String format, long predicted, boolean unreliable) {
        boolean sameFormat = source.path().toLowerCase(Locale.ROOT).endsWith("." + format);
        return new SourceComparison(source.bytes(), predicted, source.bytes() - predicted,
                !sameFormat ? "format-conversion; size-only-comparison" : predicted >= source.bytes() ? "keep-source-unless-rewrite-required"
                        : unreliable ? "verify-savings; unreliable-forecast" : "rewrite-candidate; savings-not-guaranteed");
    }
}
