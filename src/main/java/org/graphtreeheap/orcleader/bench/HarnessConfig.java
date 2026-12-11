package org.graphtreeheap.orcleader.bench;

import org.graphtreeheap.orcleader.corpus.CsvOptions;
import org.graphtreeheap.orcleader.corpus.SampleSpec;

import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

/** Everything the matrix runner needs for one run. */
public record HarnessConfig(SampleSpec sample,
                            List<Format> formats,
                            List<CodecSpec> parquetCodecs,
                            List<OrcCandidate> orcCandidates,
                            List<String> columns,
                            Path tempDir,
                            CsvOptions csvOptions,
                            boolean verify,
                            TimingProtocol timing) {
    public HarnessConfig(SampleSpec sample, List<Format> formats, List<CodecSpec> parquetCodecs,
                         List<OrcCandidate> orcCandidates, List<String> columns, Path tempDir,
                         CsvOptions csvOptions, boolean verify) {
        this(sample, formats, parquetCodecs, orcCandidates, columns, tempDir, csvOptions, verify,
                TimingProtocol.defaults());
    }


    public HarnessConfig {
        Objects.requireNonNull(sample, "sample");
        Objects.requireNonNull(timing, "timing");
        formats = List.copyOf(formats);
        parquetCodecs = List.copyOf(parquetCodecs);
        orcCandidates = List.copyOf(orcCandidates);
        columns = List.copyOf(columns);
        Objects.requireNonNull(tempDir, "tempDir");
        if (formats.isEmpty()) {
            throw new IllegalArgumentException("no output formats selected");
        }
    }

    public static HarnessConfig defaults(Path tempDir) {
        return new HarnessConfig(
                new SampleSpec(20_000, 4),
                List.of(Format.PARQUET, Format.ORC),
                List.of(
                        new CodecSpec(org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED, -1),
                        new CodecSpec(org.apache.parquet.hadoop.metadata.CompressionCodecName.SNAPPY, -1),
                        new CodecSpec(org.apache.parquet.hadoop.metadata.CompressionCodecName.GZIP, 6),
                        new CodecSpec(org.apache.parquet.hadoop.metadata.CompressionCodecName.ZSTD, 3),
                        new CodecSpec(org.apache.parquet.hadoop.metadata.CompressionCodecName.LZ4_RAW, -1)),
                List.of(
                        new OrcCandidate(org.apache.orc.CompressionKind.SNAPPY,
                                org.apache.orc.OrcFile.EncodingStrategy.SPEED,
                                org.apache.orc.OrcFile.CompressionStrategy.SPEED),
                        new OrcCandidate(org.apache.orc.CompressionKind.ZSTD,
                                org.apache.orc.OrcFile.EncodingStrategy.SPEED,
                                org.apache.orc.OrcFile.CompressionStrategy.SPEED),
                        new OrcCandidate(org.apache.orc.CompressionKind.ZSTD,
                                org.apache.orc.OrcFile.EncodingStrategy.COMPRESSION,
                                org.apache.orc.OrcFile.CompressionStrategy.COMPRESSION)),
                List.of(),
                tempDir,
                null,
                true);
    }
}
