package org.graphtreeheap.orcleader.bench;

import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.graphtreeheap.orcleader.corpus.CorpusIO;
import org.graphtreeheap.orcleader.corpus.SampleSpec;
import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.ColumnType;
import org.graphtreeheap.orcleader.table.Table;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Builds the M0 ground-truth matrix: for every selected column and every
 * feasible candidate, write a one-column file, measure the exact bytes and the
 * write/read time, verify the values round-trip, and record one row.
 */
public final class MatrixRunner {

    private final HarnessConfig config;

    public MatrixRunner(HarnessConfig config) {
        this.config = config;
    }

    public List<MatrixRow> run(List<Path> corpora) throws IOException {
        List<MatrixRow> rows = new ArrayList<>();
        Path tempRoot = config.tempDir();
        Files.createDirectories(tempRoot);
        try (var temp = new TempDirectory(tempRoot)) {
            for (Path corpus : corpora) {
                System.out.println("reading " + corpus);
                Table table = CorpusIO.read(corpus, config.sample(), config.columns(), config.csvOptions());
                Table selected = config.columns().isEmpty() ? table : table.select(config.columns());
                System.out.printf(Locale.ROOT, "  %d rows sampled from %s, %d columns%n",
                        table.rowCount(), corpus.getFileName(), selected.columns().size());
                for (Column column : selected.columns()) {
                    if (config.formats().contains(Format.PARQUET)) {
                        rows.addAll(runParquet(corpus, table, column));
                    }
                    if (config.formats().contains(Format.ORC)) {
                        rows.addAll(runOrc(corpus, table, column, temp.path()));
                    }
                }
            }
        }
        return rows;
    }

    private List<MatrixRow> runParquet(Path corpus, Table table, Column column) {
        List<MatrixRow> rows = new ArrayList<>();
        for (org.apache.parquet.column.Encoding encoding : parquetEncodings(column.type())) {
            for (CodecSpec codec : config.parquetCodecs()) {
                ParquetCandidate candidate = new ParquetCandidate(encoding, codec.codec(), codec.level());
                long writeStart = System.nanoTime();
                try {
                    ParquetWriteResult result = ParquetColumnWriter.write(column, candidate);
                    long writeNanos = System.nanoTime() - writeStart;
                    long readNanos = 0;
                    boolean verified = false;
                    if (config.verify()) {
                        long readStart = System.nanoTime();
                        verified = ParquetVerifier.verify(result.bytes(), column);
                        readNanos = System.nanoTime() - readStart;
                        if (!verified) {
                            rows.add(row(corpus, table, column, "PARQUET", encoding.name(),
                                    codec.codec().name(), codec.level(), result.bytes().length,
                                    result.encodedBytes(), result.compressedBytes(), writeNanos,
                                    readNanos, false, result.encodings(), "error: round-trip mismatch"));
                            continue;
                        }
                    }
                    rows.add(row(corpus, table, column, "PARQUET", encoding.name(),
                            codec.codec().name(), codec.level(), result.bytes().length,
                            result.encodedBytes(), result.compressedBytes(), writeNanos,
                            readNanos, verified, result.encodings(),
                            config.verify() ? "ok" : "unverified"));
                } catch (Exception e) {
                    rows.add(failureRow(corpus, table, column, "PARQUET", encoding.name(),
                            codec.label(), codec.level(), e));
                }
            }
        }
        return rows;
    }

    private List<MatrixRow> runOrc(Path corpus, Table table, Column column, Path tempDir) {
        List<MatrixRow> rows = new ArrayList<>();
        Map<OrcFile.EncodingStrategy, Long> uncompressedBytes = new EnumMap<>(OrcFile.EncodingStrategy.class);
        Path file = tempDir.resolve("candidate.orc");
        for (OrcCandidate candidate : config.orcCandidates()) {
            long writeStart = System.nanoTime();
            try {
                long encodedBytes = uncompressedBytes.computeIfAbsent(candidate.encodingStrategy(), strategy -> {
                    Path baseline = tempDir.resolve("baseline-" + strategy.name() + ".orc");
                    OrcCandidate none = new OrcCandidate(CompressionKind.NONE, strategy,
                            OrcFile.CompressionStrategy.SPEED);
                    try {
                        long bytes = OrcColumnWriter.write(baseline, column, none).bytes();
                        Files.deleteIfExists(baseline);
                        return bytes;
                    } catch (IOException e) {
                        throw new RuntimeException("baseline ORC write failed", e);
                    }
                });
                OrcWriteResult result = OrcColumnWriter.write(file, column, candidate);
                long writeNanos = System.nanoTime() - writeStart;
                long readNanos = 0;
                boolean verified = false;
                if (config.verify()) {
                    long readStart = System.nanoTime();
                    Table readBack = org.graphtreeheap.orcleader.corpus.OrcTableReader.read(
                            result.file(), new SampleSpec(column.size(), 1), List.of(column.name()));
                    verified = readBack.column(column.name()).equals(column);
                    readNanos = System.nanoTime() - readStart;
                    if (!verified) {
                        rows.add(row(corpus, table, column, "ORC", "ORC_ADAPTIVE",
                                candidate.codec().name(), -1, result.bytes(), encodedBytes,
                                result.bytes(), writeNanos, readNanos, false, "",
                                "error: round-trip mismatch"));
                        continue;
                    }
                }
                rows.add(row(corpus, table, column, "ORC", "ORC_ADAPTIVE",
                        candidate.label(), -1, result.bytes(), encodedBytes, result.bytes(),
                        writeNanos, readNanos, verified, "", config.verify() ? "ok" : "unverified"));
            } catch (Exception e) {
                rows.add(failureRow(corpus, table, column, "ORC", "ORC_ADAPTIVE",
                        candidate.label(), -1, e));
            } finally {
                try {
                    Files.deleteIfExists(file);
                } catch (IOException ignored) {
                    // best effort; the temp directory is removed at the end of the run
                }
            }
        }
        return rows;
    }

    private MatrixRow row(Path corpus, Table table, Column column, String format, String encoding,
                          String codec, int level, long fileBytes, long encodedBytes,
                          long compressedBytes, long writeNanos, long readNanos,
                          boolean verified, String actualEncodings, String status) {
        return new MatrixRow(corpus.toString(), column.name(), column.type().toString(), format,
                encoding, codec, level, table.rowCount(), table.sourceRowCount(), fileBytes,
                encodedBytes, compressedBytes, writeNanos, readNanos, verified, actualEncodings,
                status);
    }

    private MatrixRow failureRow(Path corpus, Table table, Column column, String format,
                                 String encoding, String codec, int level, Exception error) {
        String message = error.getClass().getSimpleName() + ": " + error.getMessage();
        return new MatrixRow(corpus.toString(), column.name(), column.type().toString(), format,
                encoding, codec, level, table.rowCount(), table.sourceRowCount(), 0, 0, 0,
                0, 0, false, "", "error: " + message);
    }

    public static List<org.apache.parquet.column.Encoding> parquetEncodings(ColumnType type) {
        return switch (type.kind()) {
            case BOOLEAN -> List.of(org.apache.parquet.column.Encoding.PLAIN);
            case INT32, DATE, INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> List.of(
                    org.apache.parquet.column.Encoding.PLAIN,
                    org.apache.parquet.column.Encoding.RLE_DICTIONARY,
                    org.apache.parquet.column.Encoding.DELTA_BINARY_PACKED);
            case FLOAT, DOUBLE -> List.of(
                    org.apache.parquet.column.Encoding.PLAIN,
                    org.apache.parquet.column.Encoding.RLE_DICTIONARY,
                    org.apache.parquet.column.Encoding.BYTE_STREAM_SPLIT);
            case STRING, BINARY -> List.of(
                    org.apache.parquet.column.Encoding.PLAIN,
                    org.apache.parquet.column.Encoding.RLE_DICTIONARY,
                    org.apache.parquet.column.Encoding.DELTA_LENGTH_BYTE_ARRAY,
                    org.apache.parquet.column.Encoding.DELTA_BYTE_ARRAY);
            case DECIMAL -> type.precision() <= 18
                    ? List.of(
                            org.apache.parquet.column.Encoding.PLAIN,
                            org.apache.parquet.column.Encoding.RLE_DICTIONARY,
                            org.apache.parquet.column.Encoding.DELTA_BINARY_PACKED)
                    : List.of(
                            org.apache.parquet.column.Encoding.PLAIN,
                            org.apache.parquet.column.Encoding.RLE_DICTIONARY,
                            org.apache.parquet.column.Encoding.DELTA_LENGTH_BYTE_ARRAY,
                            org.apache.parquet.column.Encoding.DELTA_BYTE_ARRAY);
        };
    }

    private static final class TempDirectory implements AutoCloseable {

        private final Path path;

        private TempDirectory(Path parent) throws IOException {
            this.path = Files.createTempDirectory(parent, "matrix-");
        }

        private Path path() {
            return path;
        }

        @Override
        public void close() throws IOException {
            try (var walk = Files.walk(path)) {
                List<Path> files = walk.sorted(java.util.Comparator.reverseOrder()).toList();
                for (Path file : files) {
                    Files.deleteIfExists(file);
                }
            }
        }
    }
}
