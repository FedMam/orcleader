package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.corpus.CsvOptions;
import org.graphtreeheap.orcleader.corpus.SampleSpec;

import java.util.List;
import java.util.Objects;

/** Everything one {@code analyze} run needs. */
public record AnalyzeConfig(
        SampleSpec sample,
        List<String> columns,
        CsvOptions csvOptions,
        ProfilerConfig profiler) {

    public AnalyzeConfig {
        Objects.requireNonNull(sample, "sample");
        columns = List.copyOf(columns);
        Objects.requireNonNull(profiler, "profiler");
    }

    public static AnalyzeConfig defaults() {
        return new AnalyzeConfig(
                SampleSpec.defaultSpec(),
                List.of(),
                null,
                ProfilerConfig.defaults());
    }
}
