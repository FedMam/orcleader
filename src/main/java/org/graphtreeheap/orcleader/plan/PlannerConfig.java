package org.graphtreeheap.orcleader.plan;

import org.graphtreeheap.orcleader.bench.CodecSpec;
import org.graphtreeheap.orcleader.corpus.CsvOptions;
import org.graphtreeheap.orcleader.corpus.SampleSpec;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import java.nio.file.Path;
import java.util.List;

/** Search budgets apply to alternatives; bounded baseline and finalist validation are mandatory. */
public record PlannerConfig(SampleSpec sample, long maxSampleBytes, List<ParquetLayout> layouts,
                            List<CodecSpec> codecs, int maxGroupProbes, int maxAlternativeEvaluations,
                            long maxMillis, boolean fullScan, CsvOptions csvOptions, Path tempDir) {
    public PlannerConfig {
        layouts = List.copyOf(layouts); codecs = List.copyOf(codecs);
        if (layouts.isEmpty() || codecs.isEmpty() || layouts.stream().distinct().count() != layouts.size()
                || codecs.stream().distinct().count() != codecs.size() || maxSampleBytes < 1 || maxGroupProbes < 1
                || maxAlternativeEvaluations < 0 || maxMillis < 1 || sample == null || tempDir == null
                || !codecs.contains(new CodecSpec(CompressionCodecName.UNCOMPRESSED, -1))) {
            throw new IllegalArgumentException("invalid planner budget/space; UNCOMPRESSED baseline must be included");
        }
    }
    public static PlannerConfig defaults(Path temp) {
        return new PlannerConfig(new SampleSpec(65536, 4), 64L * 1024 * 1024, ParquetLayout.defaults(),
                List.of(new CodecSpec(CompressionCodecName.UNCOMPRESSED, -1), new CodecSpec(CompressionCodecName.SNAPPY, -1),
                        new CodecSpec(CompressionCodecName.ZSTD, 3)),
                4, 256, 120000, false, null, temp);
    }
}
