package org.graphtreeheap.orcleader.cli;

import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.graphtreeheap.orcleader.bench.CodecSpec;
import org.graphtreeheap.orcleader.bench.Format;
import org.graphtreeheap.orcleader.bench.HarnessConfig;
import org.graphtreeheap.orcleader.bench.MatrixOutput;
import org.graphtreeheap.orcleader.bench.MatrixRow;
import org.graphtreeheap.orcleader.bench.MatrixRunner;
import org.graphtreeheap.orcleader.bench.OrcCandidate;
import org.graphtreeheap.orcleader.corpus.CsvOptions;
import org.graphtreeheap.orcleader.corpus.SampleSpec;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/** {@code orcleader matrix} — the M0 measurement harness entry point. */
public final class Main {

    private Main() {
    }

    public static void main(String[] args) {
        try {
            int code = run(args);
            if (code != 0) {
                System.exit(code);
            }
        } catch (IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage());
            System.err.println();
            printUsage(System.err);
            System.exit(2);
        } catch (Exception e) {
            System.err.println("error: " + e);
            e.printStackTrace(System.err);
            System.exit(1);
        }
    }

    static int run(String[] args) throws IOException {
        if (args.length == 0 || args[0].equals("help") || args[0].equals("--help")
                || args[0].equals("-h")) {
            printUsage(System.out);
            return args.length == 0 ? 2 : 0;
        }
        String command = args[0];
        if (!command.equals("matrix")) {
            System.err.println("unknown command: " + command);
            printUsage(System.err);
            return 2;
        }

        List<Path> inputs = new ArrayList<>();
        Path outputDir = Path.of("target", "matrix");
        Path tempDir = Path.of("target", "matrix-tmp");
        int sampleRows = 20_000;
        int windows = 4;
        List<String> columns = List.of();
        List<Format> formats = List.of(Format.PARQUET, Format.ORC);
        List<CodecSpec> parquetCodecs = defaultParquetCodecs();
        List<OrcCandidate> orcCandidates = defaultOrcCandidates();
        boolean verify = true;
        CsvOptions csvOptions = null;

        for (int i = 1; i < args.length; i++) {
            String arg = args[i];
            switch (arg) {
                case "--input", "-i" -> inputs.add(Path.of(requireValue(args, ++i, arg)));
                case "--out", "-o" -> outputDir = Path.of(requireValue(args, ++i, arg));
                case "--temp-dir" -> tempDir = Path.of(requireValue(args, ++i, arg));
                case "--sample-rows" -> sampleRows = Integer.parseInt(requireValue(args, ++i, arg));
                case "--windows" -> windows = Integer.parseInt(requireValue(args, ++i, arg));
                case "--columns" -> columns = split(requireValue(args, ++i, arg));
                case "--format", "--formats" -> formats = split(requireValue(args, ++i, arg)).stream()
                        .map(Format::parse).toList();
                case "--codecs" -> parquetCodecs = split(requireValue(args, ++i, arg)).stream()
                        .map(CodecSpec::parse).toList();
                case "--orc-codecs" -> orcCandidates = orcCandidates(
                        split(requireValue(args, ++i, arg)));
                case "--orc-strategies" -> orcCandidates = strategies(
                        split(requireValue(args, ++i, arg)));
                case "--no-verify" -> verify = false;
                case "--csv-header" -> csvOptions = csvOptions(true, ',');
                case "--csv-delimiter" -> csvOptions = csvOptions(
                        csvOptions != null && csvOptions.header(), delimiter(requireValue(args, ++i, arg)));
                case "--keep-empty" -> csvOptions = keepEmpty(csvOptions);
                case "--help", "-h" -> {
                    printUsage(System.out);
                    return 0;
                }
                default -> throw new IllegalArgumentException("unknown option: " + arg);
            }
        }

        if (inputs.isEmpty()) {
            throw new IllegalArgumentException("--input is required");
        }
        Files.createDirectories(tempDir);
        HarnessConfig config = new HarnessConfig(
                new SampleSpec(sampleRows, windows),
                formats,
                parquetCodecs,
                orcCandidates,
                columns,
                tempDir,
                csvOptions,
                verify);

        List<MatrixRow> rows = new MatrixRunner(config).run(inputs);
        MatrixOutput.write(rows, outputDir);
        System.out.println();
        System.out.print(MatrixOutput.summary(rows));
        System.out.println("wrote " + outputDir.resolve("matrix.csv")
                + ", " + outputDir.resolve("matrix.json")
                + ", " + outputDir.resolve("summary.txt"));
        return rows.stream().anyMatch(MatrixRow::ok) ? 0 : 1;
    }

    private static CsvOptions csvOptions(boolean header, char delimiter) {
        return new CsvOptions(delimiter, header, true, delimiter == '|');
    }

    private static CsvOptions keepEmpty(CsvOptions current) {
        if (current == null) {
            return new CsvOptions(',', false, false, false);
        }
        return new CsvOptions(current.delimiter(), current.header(), false,
                current.dropTrailingDelimiter());
    }

    private static char delimiter(String text) {
        return switch (text) {
            case "\\t", "tab", "TAB" -> '\t';
            case "comma" -> ',';
            case "pipe" -> '|';
            default -> {
                if (text.length() != 1) {
                    throw new IllegalArgumentException("delimiter must be a single character: " + text);
                }
                yield text.charAt(0);
            }
        };
    }

    private static String requireValue(String[] args, int index, String option) {
        if (index >= args.length) {
            throw new IllegalArgumentException("missing value for " + option);
        }
        return args[index];
    }

    private static List<String> split(String text) {
        return Arrays.stream(text.split(","))
                .map(String::trim)
                .filter(value -> !value.isEmpty())
                .toList();
    }

    private static List<CodecSpec> defaultParquetCodecs() {
        return split("uncompressed,snappy,gzip:6,zstd:3,lz4_raw").stream()
                .map(CodecSpec::parse).toList();
    }

    private static List<OrcCandidate> defaultOrcCandidates() {
        List<OrcCandidate> candidates = new ArrayList<>();
        for (String codec : List.of("NONE", "SNAPPY", "ZLIB", "ZSTD", "LZ4")) {
            candidates.addAll(orcCandidates(CompressionKind.valueOf(codec)));
        }
        return candidates;
    }

    private static List<OrcCandidate> orcCandidates(List<String> codecs) {
        List<OrcCandidate> candidates = new ArrayList<>();
        for (String codec : codecs) {
            CompressionKind kind;
            try {
                kind = CompressionKind.valueOf(codec.toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("unknown ORC codec: " + codec
                        + " (known: NONE, SNAPPY, ZLIB, ZSTD, LZ4)", e);
            }
            candidates.addAll(orcCandidates(kind));
        }
        return candidates;
    }

    private static List<OrcCandidate> orcCandidates(CompressionKind kind) {
        List<OrcCandidate> candidates = new ArrayList<>();
        candidates.add(new OrcCandidate(kind, OrcFile.EncodingStrategy.SPEED,
                OrcFile.CompressionStrategy.SPEED));
        // With NONE the compression strategy cannot change the bytes.
        if (kind != CompressionKind.NONE) {
            candidates.add(new OrcCandidate(kind, OrcFile.EncodingStrategy.SPEED,
                    OrcFile.CompressionStrategy.COMPRESSION));
        }
        return candidates;
    }

    private static List<OrcCandidate> strategies(List<String> strategies) {
        List<OrcFile.CompressionStrategy> parsed = strategies.stream()
                .map(value -> OrcFile.CompressionStrategy.valueOf(value.toUpperCase(Locale.ROOT)))
                .toList();
        List<OrcCandidate> candidates = new ArrayList<>();
        for (OrcCandidate candidate : defaultOrcCandidates()) {
            if (parsed.contains(candidate.compressionStrategy())) {
                candidates.add(candidate);
            }
        }
        return candidates;
    }

    private static void printUsage(java.io.PrintStream out) {
        out.println("""
                orcleader — Parquet/ORC encoding measurement harness (M0)

                Usage:
                  orcleader matrix --input <file> [--input <file> ...] [options]

                Inputs:
                  .parquet, .orc, .csv, .tbl, .dat, .tsv, .txt
                  CSV/TPC files are type-inferred from the sample; header and
                  delimiter are inferred from the extension and can be overridden.

                Options:
                  -i, --input <file>        corpus file (repeatable)
                  -o, --out <dir>           output directory (default target/matrix)
                      --temp-dir <dir>      scratch directory for ORC candidates
                      --sample-rows <n>     rows sampled per file (default 20000)
                      --windows <n>         contiguous sample windows (default 4)
                      --columns <a,b,c>     only these columns
                      --format <a,b>        parquet,orc (default both)
                      --codecs <a,b>        Parquet codecs, e.g. zstd:3,gzip:9
                      --orc-codecs <a,b>    ORC codecs (default all five)
                      --orc-strategies <a,b> SPEED,COMPRESSION
                      --csv-header          first CSV line is a header
                      --csv-delimiter <c>   "," "|" "\\t" or literal character
                      --keep-empty          empty CSV field is an empty string, not NULL
                      --no-verify           skip round-trip decoding
                  -h, --help

                Outputs:
                  matrix.csv     one row per (column, encoding, codec)
                  matrix.json    the same data as JSON
                  summary.txt    per-column winners and oracle totals
                """);
    }
}
