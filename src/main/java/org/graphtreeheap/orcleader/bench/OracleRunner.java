package org.graphtreeheap.orcleader.bench;

import org.apache.hadoop.conf.Configuration;
import org.graphtreeheap.orcleader.runtime.RunMetadata;
import org.apache.orc.OrcFile;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.graphtreeheap.orcleader.corpus.*;
import org.graphtreeheap.orcleader.table.*;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;

/** Exhaustive whole-table measurements in a declared finite candidate space, with explicit budgets. */
public final class OracleRunner {
    public record Config(List<CodecSpec> parquetCodecs, List<OrcCandidate> orcCandidates,
                         List<WriteLayout> layouts, TimingProtocol timing,
                         int maxRows, long maxPayloadBytes, int maxCandidates, long maxMillis) {
        public Config {
            parquetCodecs = List.copyOf(parquetCodecs);
            orcCandidates = List.copyOf(orcCandidates);
            layouts = List.copyOf(layouts);
            Objects.requireNonNull(timing);
            if (parquetCodecs.isEmpty() || orcCandidates.isEmpty() || layouts.isEmpty()
                    || maxRows < 1 || maxPayloadBytes < 1 || maxCandidates < 1 || maxMillis < 1) {
                throw new IllegalArgumentException("empty candidate set or invalid oracle budget");
            }
        }
        public static Config defaults() {
            return new Config(List.of(new CodecSpec(CompressionCodecName.UNCOMPRESSED, -1),
                            new CodecSpec(CompressionCodecName.SNAPPY, -1)),
                    List.of(new OrcCandidate(org.apache.orc.CompressionKind.NONE, OrcFile.EncodingStrategy.SPEED,
                                    OrcFile.CompressionStrategy.SPEED), OrcColumnWriter.defaultCandidate()),
                    WriteLayout.defaults(), TimingProtocol.defaults(), 4096, 64L * 1024 * 1024, 1024, 120_000);
        }
    }

    private final Config config;
    public OracleRunner(Config config) { this.config = config; }

    public Map<String, Object> run(Path input, CsvOptions csv, Path scratch) throws IOException {
        Map<String, Object> source = RunMetadata.source(input);
        Table table = OracleInput.read(input, csv, config.maxRows(), config.maxPayloadBytes());
        Files.createDirectories(scratch);
        Path temp = Files.createTempDirectory(scratch, "oracle-");
        try {
            Map<String, Object> report = runTable(table, temp);
            if (!source.equals(RunMetadata.source(input))) throw new IOException("source changed during oracle run");
            report.put("source", source);
            report.put("csvOptions", String.valueOf(csv));
            String name = input.getFileName().toString().toLowerCase(Locale.ROOT);
            CsvOptions effective = name.endsWith(".parquet") || name.endsWith(".orc") ? null
                    : csv == null ? CsvOptions.forPath(input) : csv;
            report.put("effectiveCsvOptions", effective == null ? null : effective.toMap());
            return report;
        } finally {
            try (var files = Files.walk(temp)) {
                for (Path path : files.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
            }
        }
    }

    public Map<String, Object> runTable(Table table, Path scratch) throws IOException {
        long payload = 0;
        for (Column column : table.columns()) payload = Math.addExact(payload, column.retainedBytes());
        if (table.rowCount() == 0 || table.rowCount() > config.maxRows() || payload > config.maxPayloadBytes()) {
            throw new IOException("whole-file oracle input exceeds row/payload budget or is empty");
        }
        Files.createDirectories(scratch);
        List<List<ParquetCandidate>> choices = new ArrayList<>();
        for (Column column : table.columns()) {
            List<ParquetCandidate> candidates = new ArrayList<>();
            for (Encoding encoding : MatrixRunner.parquetEncodings(column.type())) {
                for (CodecSpec codec : config.parquetCodecs()) candidates.add(new ParquetCandidate(encoding, codec.codec(), codec.level()));
            }
            choices.add(candidates);
        }
        List<Map<String, Object>> formats = new ArrayList<>();
        for (Format format : Format.values()) {
            long declared = config.layouts().size();
            if (format == Format.PARQUET) for (var c : choices) declared = saturatedMultiply(declared, c.size());
            else declared = saturatedMultiply(declared, config.orcCandidates().size());
            List<Map<String, Object>> measurements = new ArrayList<>();
            long start = System.nanoTime();
            for (long index = 0; index < declared && measurements.size() < config.maxCandidates(); index++) {
                if ((System.nanoTime() - start) / 1_000_000 >= config.maxMillis()) break;
                int layoutIndex;
                List<ParquetCandidate> parquet = new ArrayList<>();
                OrcCandidate orc = null;
                long remaining = index;
                if (format == Format.PARQUET) {
                    for (var options : choices) {
                        parquet.add(options.get((int) (remaining % options.size())));
                        remaining /= options.size();
                    }
                    layoutIndex = (int) remaining;
                } else {
                    orc = config.orcCandidates().get((int) (remaining % config.orcCandidates().size()));
                    layoutIndex = (int) (remaining / config.orcCandidates().size());
                }
                WriteLayout layout = config.layouts().get(layoutIndex);
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("index", index);
                row.put("layout", layout.toMap());
                row.put("configuration", format == Format.PARQUET ? parquet.stream().map(Object::toString).toList() : orc.toString());
                Path file = scratch.resolve("candidate." + format.name().toLowerCase(Locale.ROOT));
                final OrcCandidate orcConfig = orc;
                try {
                    var measured = config.timing().measure(() -> {
                        if (format == Format.PARQUET) TableFileWriter.parquet(file, table, parquet, layout);
                        else TableFileWriter.orc(file, table, orcConfig, layout);
                        return Files.size(file);
                    }, bytes -> equal(table, OracleInput.read(file, null, config.maxRows(), config.maxPayloadBytes())), Long::longValue);
                    row.put("status", "ok"); row.put("verified", true);
                    row.put("fileBytes", measured.value());
                    row.put("writeNanos", measured.writeNanos()); row.put("readNanos", measured.readNanos());
                    row.put("writeTrials", measured.writeTrials()); row.put("readTrials", measured.readTrials());
                    row.put("actual", actual(file, format));
                } catch (Exception | LinkageError e) {
                    row.put("status", "unavailable-or-failed"); row.put("verified", false);
                    row.put("reason", e.getClass().getSimpleName() + ": " + e.getMessage());
                } finally { Files.deleteIfExists(file); }
                measurements.add(row);
            }
            List<Map<String, Object>> ok = measurements.stream().filter(r -> "ok".equals(r.get("status"))).toList();
            boolean complete = measurements.size() == declared && ok.size() == declared;
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("format", format.name()); result.put("declaredCandidates", declared);
            result.put("attemptedCandidates", measurements.size()); result.put("successfulCandidates", ok.size());
            result.put("complete", complete);
            Long best = ok.stream().map(r -> (Long) r.get("fileBytes")).min(Long::compare).orElse(null);
            result.put("oracleBytes", complete ? best : null);
            result.put("bestMeasuredBytes", best);
            result.put("bestCandidateIndexes", best == null ? List.of() : ok.stream()
                    .filter(r -> best.equals(r.get("fileBytes"))).map(r -> r.get("index")).toList());
            result.put("stopReason", complete ? "exhausted" : measurements.size() < declared ? "search-budget" : "candidate-failures");
            result.put("measurements", measurements); formats.add(result);
        }
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("schemaVersion", 1); report.put("measurementScope", "whole-table-file");
        report.put("rows", table.rowCount()); report.put("columns", table.columns().stream()
                .map(c -> Map.of("name", c.name(), "type", c.type().toString())).toList());
        report.put("environment", RunMetadata.environment()); report.put("timing", config.timing().toMap());
        report.put("budgets", Map.of("maxRows", config.maxRows(), "maxPayloadBytes", config.maxPayloadBytes(),
                "maxCandidatesPerFormat", config.maxCandidates(), "maxMillisPerFormat", config.maxMillis(),
                "deadline", "checked between candidates; does not interrupt an active writer"));
        report.put("candidateSpace", Map.of("parquet", choices.stream().map(c -> c.stream().map(Object::toString).toList()).toList(),
                "orc", config.orcCandidates().stream().map(Object::toString).toList(),
                "layouts", config.layouts().stream().map(WriteLayout::toMap).toList()));
        report.put("formats", formats);
        return report;
    }

    private static boolean equal(Table a, Table b) { return a.columns().equals(b.columns()); }
    private static long saturatedMultiply(long a, int b) { return a > Long.MAX_VALUE / b ? Long.MAX_VALUE : a * b; }

    private static Map<String, Object> actual(Path file, Format format) throws IOException {
        Map<String, Object> result = new LinkedHashMap<>();
        if (format == Format.PARQUET) {
            try (var reader = ParquetFileReader.open(HadoopInputFile.fromPath(
                    new org.apache.hadoop.fs.Path(file.toAbsolutePath().toString()), new Configuration()))) {
                long compressed = 0, uncompressed = 0;
                List<Object> groups = new ArrayList<>();
                for (var group : reader.getRowGroups()) {
                    List<Object> columns = new ArrayList<>();
                    for (var column : group.getColumns()) {
                        compressed += column.getTotalSize(); uncompressed += column.getTotalUncompressedSize();
                        columns.add(Map.of("path", column.getPath().toDotString(), "codec", column.getCodec().name(),
                                "encodings", column.getEncodings().stream().map(Enum::name).sorted().toList(),
                                "compressedChunkBytes", column.getTotalSize(), "uncompressedChunkBytes", column.getTotalUncompressedSize()));
                    }
                    groups.add(Map.of("rows", group.getRowCount(), "columns", columns));
                }
                result.put("rowGroups", groups); result.put("compressedColumnChunks", compressed);
                result.put("uncompressedColumnChunks", uncompressed);
                result.put("outsideColumnChunks", Files.size(file) - compressed);
            }
        } else {
            try (var reader = OrcFile.createReader(new org.apache.hadoop.fs.Path(file.toAbsolutePath().toString()),
                    OrcFile.readerOptions(new Configuration()).useUTCTimestamp(true))) {
                result.put("codec", reader.getCompressionKind().name());
                result.put("compressionBlockBytes", reader.getCompressionSize());
                result.put("rowIndexStride", reader.getRowIndexStride());
                List<Object> stripes = new ArrayList<>();
                try (var rows = reader.rows()) {
                    var implementation = (org.apache.orc.impl.RecordReaderImpl) rows;
                    for (var stripe : reader.getStripes()) {
                        var footer = implementation.readStripeFooter(stripe);
                        stripes.add(Map.of("rows", stripe.getNumberOfRows(), "indexBytes", stripe.getIndexLength(),
                                "dataBytes", stripe.getDataLength(), "footerBytes", stripe.getFooterLength(),
                                "columnEncodings", footer.getColumnsList().stream()
                                        .map(c -> Map.of("kind", c.getKind().name(), "dictionarySize", c.getDictionarySize())).toList()));
                    }
                }
                result.put("stripes", stripes);
                result.put("uncompressedColumnChunks", null);
                result.put("compressedColumnChunks", null);
            }
        }
        return result;
    }
}
