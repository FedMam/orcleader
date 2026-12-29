package org.graphtreeheap.orcleader.cli;

import org.graphtreeheap.orcleader.plan.PlannerConfig;
import org.graphtreeheap.orcleader.plan.OrcPlanner;
import org.graphtreeheap.orcleader.plan.OrcPlanIO;
import org.graphtreeheap.orcleader.plan.ParquetPlanner;
import org.graphtreeheap.orcleader.plan.PlanIO;
import org.graphtreeheap.orcleader.plan.PlanExplanation;
import org.graphtreeheap.orcleader.report.ReportFiles;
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
import org.graphtreeheap.orcleader.profile.AnalyzeConfig;
import org.graphtreeheap.orcleader.profile.ProfileRunner;
import org.graphtreeheap.orcleader.profile.ProfilerConfig;
import org.graphtreeheap.orcleader.profile.TableProfile;
import org.graphtreeheap.orcleader.report.ProfileOutput;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/** CLI entry point for analysis, measurements and Parquet planning. */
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
        return switch (args[0]) {
            case "convert", "verify" -> ConversionCli.run(args);
            case "matrix" -> runMatrix(args);
            case "oracle" -> runOracle(args);
            case "plan" -> runPlan(args);
            case "normalize-orc" -> NormalizationCli.run(args);
            case "explain" -> runExplain(args);
            case "analyze" -> runAnalyze(args);
            default -> {
                System.err.println("unknown command: " + args[0]);
                printUsage(System.err);
                yield 2;
            }
        };
    }

    private static int runMatrix(String[] args) throws IOException {
        List<Path> inputs = new ArrayList<>();
        Path outputDir = Path.of("target", "matrix");
        Path tempDir = Path.of("target", "matrix-tmp");
        int sampleRows = 20_000;
        int windows = 4;
        List<String> columns = List.of();
        List<Format> formats = List.of(Format.PARQUET, Format.ORC);
        List<CodecSpec> parquetCodecs = defaultParquetCodecs();
        List<String> orcCodecs = List.of("NONE", "SNAPPY", "ZLIB", "ZSTD", "LZ4");
        List<String> orcStrategies = List.of("SPEED", "COMPRESSION");
        boolean verify = true;
        int warmups = 1, repetitions = 3;
        Character csvDelimiter = null;
        boolean csvHeader = false;
        boolean keepEmpty = false;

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
                case "--orc-codecs" -> orcCodecs = split(requireValue(args, ++i, arg));
                case "--orc-strategies" -> orcStrategies = split(requireValue(args, ++i, arg));
                case "--warmups" -> warmups = Integer.parseInt(requireValue(args, ++i, arg));
                case "--repetitions" -> repetitions = Integer.parseInt(requireValue(args, ++i, arg));
                case "--no-verify" -> verify = false;
                case "--csv-header" -> csvHeader = true;
                case "--csv-delimiter" -> csvDelimiter = delimiter(requireValue(args, ++i, arg));
                case "--keep-empty" -> keepEmpty = true;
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
        List<OrcCandidate> orcCandidates = orcCandidates(orcCodecs, orcStrategies);
        Files.createDirectories(tempDir);
        List<MatrixRow> rows = new ArrayList<>();
        for (Path input : inputs) {
            HarnessConfig config = new HarnessConfig(
                    new SampleSpec(sampleRows, windows), formats, parquetCodecs, orcCandidates,
                    columns, tempDir, csvOptions(input, csvDelimiter, csvHeader, keepEmpty), verify,
                    new org.graphtreeheap.orcleader.bench.TimingProtocol(warmups, repetitions));
            rows.addAll(new MatrixRunner(config).run(List.of(input)));
        }
        MatrixOutput.write(rows, outputDir);
        var provenance = new java.util.LinkedHashMap<String, Object>();
        provenance.put("measurementScope", "one-column-contiguous-sample-window");
        provenance.put("environment", org.graphtreeheap.orcleader.runtime.RunMetadata.environment());
        provenance.put("timing", new org.graphtreeheap.orcleader.bench.TimingProtocol(warmups, repetitions).toMap());
        provenance.put("sample", java.util.Map.of("maxRows", sampleRows, "windows", windows, "columns", columns));
        var sources = new ArrayList<Object>();
        for (Path input : inputs) sources.add(org.graphtreeheap.orcleader.runtime.RunMetadata.source(input));
        provenance.put("sources", sources);
        provenance.put("formats", formats);
        provenance.put("parquetCodecs", parquetCodecs.stream().map(Object::toString).toList());
        provenance.put("orcCandidates", orcCandidates.stream().map(Object::toString).toList());
        var csvSettings = new ArrayList<String>();
        for (Path input : inputs) csvSettings.add(csvOptions(input, csvDelimiter, csvHeader, keepEmpty).toString());
        provenance.put("csvOptions", csvSettings);
        provenance.put("sizeSemantics", "fileBytes includes all overhead; column chunk metrics include page headers and levels; -1 means unavailable");
        provenance.put("dictionaryStrategy", "RLE_DICTIONARY requests adaptive dictionary with PLAIN fallback; inspect actualEncodings");
        Files.writeString(outputDir.resolve("run.json"), org.graphtreeheap.orcleader.report.Json.pretty(provenance));
        System.out.println();
        System.out.print(MatrixOutput.summary(rows));
        System.out.println("wrote " + outputDir.resolve("matrix.csv")
                + ", " + outputDir.resolve("matrix.json")
                + ", " + outputDir.resolve("summary.txt"));
        return !rows.isEmpty() && rows.stream().allMatch(MatrixRow::ok) ? 0 : 1;
    }

    private static int runOracle(String[] args) throws IOException {
        Path input = null;
        Path out = Path.of("target", "oracle.json");
        Path scratch = Path.of("target", "oracle-tmp");
        var defaults = org.graphtreeheap.orcleader.bench.OracleRunner.Config.defaults();
        int maxRows = defaults.maxRows(), maxCandidates = defaults.maxCandidates();
        long maxBytes = defaults.maxPayloadBytes(), maxMillis = defaults.maxMillis();
        int warmups = defaults.timing().warmups(), repetitions = defaults.timing().repetitions();
        Character csvDelimiter = null;
        boolean csvHeader = false, keepEmpty = false;
        for (int i = 1; i < args.length; i++) {
            String arg = args[i];
            switch (arg) {
                case "--input", "-i" -> {
                    if (input != null) throw new IllegalArgumentException("oracle accepts one input");
                    input = Path.of(requireValue(args, ++i, arg));
                }
                case "--out", "-o" -> out = Path.of(requireValue(args, ++i, arg));
                case "--temp-dir" -> scratch = Path.of(requireValue(args, ++i, arg));
                case "--max-rows" -> maxRows = Integer.parseInt(requireValue(args, ++i, arg));
                case "--max-payload-bytes" -> maxBytes = Long.parseLong(requireValue(args, ++i, arg));
                case "--max-candidates" -> maxCandidates = Integer.parseInt(requireValue(args, ++i, arg));
                case "--max-millis" -> maxMillis = Long.parseLong(requireValue(args, ++i, arg));
                case "--warmups" -> warmups = Integer.parseInt(requireValue(args, ++i, arg));
                case "--repetitions" -> repetitions = Integer.parseInt(requireValue(args, ++i, arg));
                case "--csv-header" -> csvHeader = true;
                case "--csv-delimiter" -> csvDelimiter = delimiter(requireValue(args, ++i, arg));
                case "--keep-empty" -> keepEmpty = true;
                case "--help", "-h" -> { printUsage(System.out); return 0; }
                default -> throw new IllegalArgumentException("unknown oracle option: " + arg);
            }
        }
        if (input == null) throw new IllegalArgumentException("--input is required");
        ReportFiles.requireDistinct(input, out);
        var config = new org.graphtreeheap.orcleader.bench.OracleRunner.Config(defaults.parquetCodecs(),
                defaults.orcCandidates(), defaults.layouts(),
                new org.graphtreeheap.orcleader.bench.TimingProtocol(warmups, repetitions),
                maxRows, maxBytes, maxCandidates, maxMillis);
        var report = new org.graphtreeheap.orcleader.bench.OracleRunner(config).run(input,
                csvOptions(input, csvDelimiter, csvHeader, keepEmpty), scratch);
        ReportFiles.write(input, out, org.graphtreeheap.orcleader.report.Json.pretty(report));
        System.out.println("wrote " + out);
        boolean complete = ((List<?>) report.get("formats")).stream()
                .allMatch(value -> Boolean.TRUE.equals(((java.util.Map<?, ?>) value).get("complete")));
        System.out.println(complete ? "complete whole-file oracle" : "partial search; see stopReason and candidate failures");
        return complete ? 0 : 1;
    }

    private static int runPlan(String[] args) throws IOException {
        Path input = null, output = Path.of("target", "plan.json"), oracle = null, csvSchema = null, temp = Path.of("target", "plan-tmp");
        String format = "parquet";
        var defaults = PlannerConfig.defaults(temp);
        int rows = defaults.sample().maxRows(), windows = defaults.sample().windows();
        int candidates = defaults.maxAlternativeEvaluations(), groupProbes = defaults.maxGroupProbes();
        long bytes = defaults.maxSampleBytes(), millis = defaults.maxMillis();
        boolean fullScan = false, header = false, keepEmpty = false, sampleRowsSet = false;
        Character csvDelimiter = null;
        for (int i = 1; i < args.length; i++) {
            String arg = args[i];
            switch (arg) {
                case "--input", "-i" -> {
                    if (input != null) throw new IllegalArgumentException("plan accepts one input");
                    input = Path.of(requireValue(args, ++i, arg));
                }
                case "--out", "-o" -> output = Path.of(requireValue(args, ++i, arg));
                case "--csv-schema" -> csvSchema = Path.of(requireValue(args, ++i, arg));
                case "--format" -> format = requireValue(args, ++i, arg).toLowerCase(java.util.Locale.ROOT);
                case "--oracle" -> oracle = Path.of(requireValue(args, ++i, arg));
                case "--temp-dir" -> temp = Path.of(requireValue(args, ++i, arg));
                case "--sample-rows" -> { rows = Integer.parseInt(requireValue(args, ++i, arg)); sampleRowsSet = true; }
                case "--windows" -> windows = Integer.parseInt(requireValue(args, ++i, arg));
                case "--max-sample-bytes" -> bytes = Long.parseLong(requireValue(args, ++i, arg));
                case "--max-candidates" -> candidates = Integer.parseInt(requireValue(args, ++i, arg));
                case "--max-millis" -> millis = Long.parseLong(requireValue(args, ++i, arg));
                case "--group-probes" -> groupProbes = Integer.parseInt(requireValue(args, ++i, arg));
                case "--full-scan" -> fullScan = true;
                case "--csv-header" -> header = true;
                case "--csv-delimiter" -> csvDelimiter = delimiter(requireValue(args, ++i, arg));
                case "--keep-empty" -> keepEmpty = true;
                case "--help", "-h" -> { printUsage(System.out); return 0; }
                default -> throw new IllegalArgumentException("unknown plan option: " + arg);
            }
        }
        if (input == null) throw new IllegalArgumentException("--input is required");
        ReportFiles.requireDistinct(input, output);
        if (oracle != null) ReportFiles.requireDistinct(oracle, output);
        if (csvSchema != null) ReportFiles.requireDistinct(csvSchema, output);
        if (format.equals("orc") && !sampleRowsSet) rows = 65536;
        var config = new PlannerConfig(new SampleSpec(rows, windows), bytes,
                defaults.layouts(), defaults.codecs(), groupProbes, candidates, millis, fullScan,
                csvOptions(input, csvDelimiter, header, keepEmpty), temp);
        if (format.equals("orc")) {
            if (oracle != null) throw new IllegalArgumentException("--oracle comparison currently requires Parquet; ORC search evidence is in trials");
            var orcPlan = new OrcPlanner(config).run(input, csvSchema);
            OrcPlanIO.write(orcPlan, output);
            System.out.print(OrcPlanIO.explain(orcPlan));
            System.out.println("wrote " + output); return 0;
        }
        if (!format.equals("parquet")) throw new IllegalArgumentException("unsupported output format: " + format);
        var plan = new ParquetPlanner(config).run(input, oracle, csvSchema);
        PlanIO.write(plan, output);
        System.out.print(PlanExplanation.render(plan));
        System.out.println("wrote " + output);
        return 0;
    }

    private static int runExplain(String[] args) throws IOException {
        if (args.length != 3 || !args[1].equals("--plan")) throw new IllegalArgumentException("usage: explain --plan <file>");
        if (OrcPlanIO.isOrc(Path.of(args[2]))) {
            System.out.print(OrcPlanIO.explain(OrcPlanIO.read(Path.of(args[2])))); return 0;
        }
        var plan = PlanIO.read(Path.of(args[2]));
        System.out.print(PlanExplanation.render(plan));
        return 0;
    }

    private static int runAnalyze(String[] args) throws IOException {
        List<Path> inputs = new ArrayList<>();
        Path outputDir = Path.of("target", "analyze");
        Path jsonFile = null;
        int sampleRows = 20_000;
        int windows = 4;
        boolean fullScan = false;
        int scanEntries = 1_000_000;
        long scanKeyBytes = 32L * 1024 * 1024;
        int topK = ProfilerConfig.DEFAULT_TOP_K;
        int windowSize = ProfilerConfig.DEFAULT_WINDOW_SIZE;
        int maxExactDistinct = ProfilerConfig.DEFAULT_MAX_EXACT_DISTINCT;
        int maxExactTotal = ProfilerConfig.DEFAULT_MAX_EXACT_TOTAL;
        List<String> columns = List.of();
        Character csvDelimiter = null;
        boolean csvHeader = false;
        boolean keepEmpty = false;

        for (int i = 1; i < args.length; i++) {
            String arg = args[i];
            switch (arg) {
                case "--input", "-i" -> inputs.add(Path.of(requireValue(args, ++i, arg)));
                case "--out", "-o" -> outputDir = Path.of(requireValue(args, ++i, arg));
                case "--json" -> jsonFile = Path.of(requireValue(args, ++i, arg));
                case "--sample-rows" -> sampleRows = Integer.parseInt(requireValue(args, ++i, arg));
                case "--windows" -> windows = Integer.parseInt(requireValue(args, ++i, arg));
                case "--columns" -> columns = split(requireValue(args, ++i, arg));
                case "--full-scan" -> fullScan = true;
                case "--scan-max-entries" -> scanEntries = Integer.parseInt(requireValue(args, ++i, arg));
                case "--scan-max-key-bytes" -> scanKeyBytes = Long.parseLong(requireValue(args, ++i, arg));
                case "--top-k" -> topK = Integer.parseInt(requireValue(args, ++i, arg));
                case "--window-size" -> windowSize = Integer.parseInt(requireValue(args, ++i, arg));
                case "--max-exact-distinct" ->
                        maxExactDistinct = Integer.parseInt(requireValue(args, ++i, arg));
                case "--max-exact-total" ->
                        maxExactTotal = Integer.parseInt(requireValue(args, ++i, arg));
                case "--csv-header" -> csvHeader = true;
                case "--csv-delimiter" -> csvDelimiter = delimiter(requireValue(args, ++i, arg));
                case "--keep-empty" -> keepEmpty = true;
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
        if (jsonFile != null && inputs.size() > 1) {
            throw new IllegalArgumentException("--json accepts a single input");
        }

        ProfilerConfig profilerConfig = new ProfilerConfig(
                topK, windowSize, maxExactDistinct, maxExactTotal);
        for (Path input : inputs) {
            AnalyzeConfig config = new AnalyzeConfig(new SampleSpec(sampleRows, windows), columns,
                    csvOptions(input, csvDelimiter, csvHeader, keepEmpty), profilerConfig);
            ProfileRunner runner = new ProfileRunner(config);
            System.out.println("analyzing " + input);
            TableProfile profile = runner.run(input, fullScan, scanEntries, scanKeyBytes);
            System.out.println();
            System.out.print(ProfileOutput.renderText(profile));
            if (jsonFile != null) {
                ProfileOutput.writeJson(profile, jsonFile);
                System.out.println("wrote " + jsonFile);
            } else {
                ProfileOutput.Artifacts artifacts = ProfileOutput.write(profile, outputDir);
                System.out.println("wrote " + artifacts.json() + ", " + artifacts.text());
            }
        }
        return 0;
    }

    private static CsvOptions csvOptions(Path input, Character delimiter,
                                         boolean header, boolean keepEmpty) {
        CsvOptions defaults = CsvOptions.forPath(input);
        char resolvedDelimiter = delimiter == null ? defaults.delimiter() : delimiter;
        return new CsvOptions(resolvedDelimiter, header || defaults.header(),
                !keepEmpty && defaults.emptyAsNull(),
                delimiter == null ? defaults.dropTrailingDelimiter() : resolvedDelimiter == '|');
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

    private static List<OrcCandidate> orcCandidates(List<String> codecs, List<String> strategies) {
        List<OrcFile.CompressionStrategy> parsed = strategies.stream()
                .map(value -> OrcFile.CompressionStrategy.valueOf(value.toUpperCase(Locale.ROOT)))
                .distinct().toList();
        if (codecs.isEmpty() || parsed.isEmpty()) {
            throw new IllegalArgumentException("ORC codecs and strategies must not be empty");
        }
        List<OrcCandidate> candidates = new ArrayList<>();
        for (String codec : codecs.stream().distinct().toList()) {
            CompressionKind kind = CompressionKind.valueOf(codec.toUpperCase(Locale.ROOT));
            for (OrcFile.CompressionStrategy strategy : parsed) {
                candidates.add(new OrcCandidate(kind, OrcFile.EncodingStrategy.SPEED, strategy));
                // Compression strategy cannot change bytes without compression.
                if (kind == CompressionKind.NONE) {
                    break;
                }
            }
        }
        return candidates;
    }

    private static void printUsage(java.io.PrintStream out) {
        out.println("""
                orcleader — Parquet/ORC analyzer and measurement harness

                Usage:
                  orcleader analyze --input <file> [--input <file> ...] [options]
                  orcleader matrix  --input <file> [--input <file> ...] [options]
                  orcleader oracle  --input <small-file> --out <report.json> [options]
                  orcleader plan    --input <file> --out <plan.json> [options]
                  orcleader explain --plan <plan.json>
                  orcleader convert --plan <plan.json> --out <new.parquet|new.orc> [options]
                  orcleader verify  --plan <plan.json> --file <result.parquet|result.orc> [options]
                  orcleader normalize-orc --input <source.orc> --out <new.orc> [options]
                  Use convert --help or verify --help for conversion options.

                plan — Parquet column search / ORC file-wide configuration search:
                      --format <format>       parquet (default), orc
                      --csv-schema <json>     production schema for CSV output forecasts
                      --sample-rows <n>       default 65536; reduced to fit the sample byte budget
                      --windows <n>           default 4
                      --max-sample-bytes <n>  sample payload cap (default 67108864)
                      --max-candidates <n>    alternative evaluations (default 256)
                      --max-millis <n>        soft search deadline (default 120000)
                      --group-probes <n>      full groups per partial sample (default 4)
                      --full-scan             add full-source cardinality evidence
                      --oracle <file>         Parquet: compare with a matching stage-1 oracle report
                      --temp-dir <dir>        scratch directory (default target/plan-tmp)
                      Baseline and final multi-column validation always run.
                      Parquet: UNCOMPRESSED,SNAPPY,ZSTD(3). ORC: NONE,ZSTD; 48 file-wide configurations.
                      ORC strategies, dictionary thresholds, stripe/block/index settings are persisted.
                      Incomplete search returns a verified configuration with explicit flags.

                oracle — exhaustive finite whole-table measurements (Parquet and ORC):
                      --max-rows <n>          reject larger inputs (default 4096)
                      --max-payload-bytes <n> input payload budget (default 67108864)
                      --max-candidates <n>    search cap per format (default 1024)
                      --max-millis <n>        soft deadline per format (default 120000)
                      --warmups <n>          default 1
                      --repetitions <n>      default 3
                      --temp-dir <dir>       scratch files (default target/oracle-tmp)
                      CSV delimiter/header/empty options are shared with analyze.
                      Candidate space and layouts are declared in every report.
                      Incomplete search reports bestMeasuredBytes, never oracleBytes.

                Inputs:
                  .parquet, .orc, .csv, .tbl, .dat, .tsv, .txt
                  CSV/TPC files are type-inferred from the sample; header and
                  delimiter are inferred from the extension and can be overridden.
                  Parquet reads reject selected chunks above 128 MiB per row group
                  before loading them; the Java reader overload accepts another limit.

                analyze — metadata reader + column profiler (M1):
                  -i, --input <file>        file to analyze (repeatable)
                  -o, --out <dir>           output directory (default target/analyze)
                      --json <file>         write JSON here (single input only)
                      --sample-rows <n>     rows sampled per file (default 20000)
                      --windows <n>         contiguous sample windows (default 4)
                      --columns <a,b,c>     only these columns
                      --full-scan           full-source cardinality and dictionary growth
                      --scan-max-entries <n> total exact entries (default 1000000)
                      --scan-max-key-bytes <n> retained key bytes (default 33554432)
                      --top-k <n>           frequent values/deltas per column (default 5)
                      --window-size <n>     rows per local-sortedness window (default 1024)
                      --max-exact-distinct <n> per-column exact cardinality cap
                      --max-exact-total <n> whole-table exact cardinality budget
                      --csv-header          first CSV line is a header
                      --csv-delimiter <c>   "," "|" "\\t" or literal character
                      --keep-empty          empty CSV field is an empty string, not NULL
                  -h, --help

                matrix — ground-truth encoding/codec measurement (M0):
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
                      --warmups <n>         default 1
                      --repetitions <n>     default 3, median timing
                      --no-verify           skip round-trip decoding

                Outputs:
                  analyze: <name>-<source-id>.json and .txt per input
                  matrix:  matrix.csv, matrix.json, summary.txt
                           candidates are measured per contiguous sample window;
                           sample_window (CSV) / sampleWindow (JSON) identifies it
                """);
    }
}
