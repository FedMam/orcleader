package org.graphtreeheap.orcleader.convert;

import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.corpus.*;
import org.graphtreeheap.orcleader.plan.*;
import org.graphtreeheap.orcleader.report.Json;
import org.graphtreeheap.orcleader.runtime.RunMetadata;
import org.graphtreeheap.orcleader.table.Table;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import java.io.IOException;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;

/** Local, no-overwrite publication only after closing and independently decoding both full files. */
public final class ParquetConversion {
    private static final ParquetCandidate BASE = new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1);
    private ParquetConversion() { }

    public static ConversionReport convert(Path planPath, Path input, Path output, ConversionOptions options) throws IOException {
        if (Files.exists(output, LinkOption.NOFOLLOW_LINKS)) throw new IOException("output already exists: " + output);
        if (output.toAbsolutePath().getFileName() == null) throw new IOException("invalid output path");
        Binding binding = bind(planPath, input, options);
        for (Path protectedPath : Arrays.asList(binding.input(), planPath, options.csvSchema())) {
            if (protectedPath != null && protectedPath.toAbsolutePath().normalize().equals(output.toAbsolutePath().normalize())) throw new IOException("output aliases protected input");
        }
        Path parent = output.toAbsolutePath().getParent(); Files.createDirectories(parent);
        Path target = parent.toRealPath().resolve(output.getFileName());
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) throw new IOException("output already exists");
        Path directory = Files.createTempDirectory(target.getParent(), ".orcleader-");
        try {
            Path selected = directory.resolve("selected.parquet"), baseline = directory.resolve("baseline.parquet");
            var digest = writeSource(binding, selected, baseline, options);
            var report = check(binding, selected, baseline, digest, options);
            binding.identity().unchanged(binding.input());
            // link() is an atomic CREATE_NEW operation. move(ATOMIC_MOVE) may replace an existing target.
            Files.createLink(target, selected);
            return report;
        } finally { remove(directory); }
    }
    public static ConversionReport verify(Path planPath, Path input, Path file, ConversionOptions options) throws IOException {
        Binding binding = bind(planPath, input, options);
        Identity outputIdentity = Identity.capture(file);
        Path directory = Files.createTempDirectory("orcleader-verify-");
        try {
            Path baseline = directory.resolve("baseline.parquet");
            var digest = writeSource(binding, null, baseline, options);
            var report = check(binding, file, baseline, digest, options);
            binding.identity().unchanged(binding.input()); outputIdentity.unchanged(file);
            return report;
        } finally { remove(directory); }
    }
    private record Binding(ParquetPlan plan, Path input, String planSha, Identity identity, ConversionSchema schema,
                           List<ParquetCandidate> selected, Map<String, String> selectedMetadata, Map<String, String> baselineMetadata) { }
    private static Binding bind(Path planPath, Path override, ConversionOptions options) throws IOException {
        Identity planIdentity = Identity.capture(planPath);
        ParquetPlan plan = PlanIO.read(planPath); planIdentity.unchanged(planPath);
        Path input = override == null ? Path.of(plan.source().path()) : override;
        Identity identity = Identity.capture(input);
        if (!identity.sha().equals(plan.source().sha256()) || identity.bytes() != plan.source().bytes()) throw new IOException("source SHA-256/size differs from the plan");
        String name = input.getFileName().toString().toLowerCase(Locale.ROOT);
        if (name.endsWith(".parquet")) FileInspection.footerSize(input);
        var schema = ConversionSchema.admit(input, plan, options);
        if (plan.outputForecast() != null && plan.outputForecast().available() && !schema.parquet().toString().equals(plan.outputForecast().outputSchema())) throw new IOException("conversion schema differs from output forecast; rebuild the plan with --csv-schema");
        var layout = plan.selected().layout(); long groups = (plan.source().rows() - 1) / layout.rowGroupRows() + 1;
        long minimumGroupBytes = 64L * plan.schema().size() + Math.min(plan.source().rows(), layout.rowGroupRows()) * 16L * plan.schema().size();
        if (groups > options.maxColumnChunks() / plan.schema().size()) throw new IOException("output exceeds --max-column-chunks; footer cardinality limit");
        if (minimumGroupBytes > options.maxGroupBytes() || layout.pageBytes() > options.maxGroupBytes() || layout.dictionaryBytes() > options.maxGroupBytes()) throw new IOException("planned row group cannot fit --max-group-bytes");
        var choices = plan.selected().columns().stream().map(ParquetPlan.ColumnPlan::selected).toList();
        checkVersions(plan, name, choices);
        RowGroupStream.capabilities(choices, layout);
        return new Binding(plan, input, planIdentity.sha(), identity, schema, choices,
                metadata(schema, planIdentity.sha(), plan, choices), metadata(schema, planIdentity.sha(), plan, Collections.nCopies(choices.size(), BASE)));
    }
    private static void checkVersions(ParquetPlan plan, String sourceName, List<ParquetCandidate> choices) throws IOException {
        var environment = RunMetadata.environment();
        for (String key : sourceName.endsWith(".orc") ? List.of("parquet", "hadoop", "orc") : List.of("parquet", "hadoop")) {
            if (!Objects.equals(plan.versions().get(key), environment.get(key))) throw new IOException("plan library version mismatch: " + key);
        }
        var libraries = (Map<?, ?>) environment.get("codecLibraries");
        for (var choice : choices) {
            String key = switch (choice.codec()) { case SNAPPY -> "snappy"; case GZIP -> "gzip"; case ZSTD -> "zstd"; case LZ4, LZ4_RAW -> "lz4"; default -> null; };
            if (key != null && !Objects.equals(plan.versions().get("codecLibraries." + key), libraries.get(key))) throw new IOException("plan codec version mismatch: " + key);
        }
    }
    static Map<String, String> metadata(ConversionSchema schema, String planSha, ParquetPlan plan, List<ParquetCandidate> choices) {
        var result = new TreeMap<>(schema.metadata());
        String key = "orcleader.conversion.v1"; int suffix = 0;
        while (result.containsKey(key)) key = "orcleader.conversion.v1." + ++suffix;
        var receipt = new TreeMap<String, Object>(); var layout = plan.selected().layout();
        receipt.put("writer", "streaming-parquet-v1"); receipt.put("planSha256", planSha); receipt.put("sourceSha256", plan.source().sha256());
        receipt.put("rowGroupRows", layout.rowGroupRows()); receipt.put("pageBytes", layout.pageBytes()); receipt.put("dictionaryBytes", layout.dictionaryBytes());
        receipt.put("columns", choices.stream().map(ParquetCandidate::toString).toList()); receipt.put("statisticsTruncateBytes", 4096);
        result.put(key, Json.compact(receipt)); return Collections.unmodifiableMap(result);
    }
    private static DataDigest.Result writeSource(Binding binding, Path selected, Path baseline, ConversionOptions options) throws IOException {
        var plan = binding.plan(); var digest = new DataDigest(plan); var layout = plan.selected().layout();
        try (var actual = selected == null ? null : new RowGroupStream(selected, binding.schema().parquet(), binding.selected(), layout, binding.selectedMetadata());
             var base = new RowGroupStream(baseline, binding.schema().parquet(), Collections.nCopies(binding.selected().size(), BASE), layout, binding.baselineMetadata())) {
            var groups = new GroupAccumulator(layout.rowGroupRows(), options.maxGroupBytes(), group -> { if (actual != null) actual.group(group); base.group(group); });
            scan(binding.input(), plan.source().csvOptions(), options, batch -> { digest.accept(batch); groups.accept(batch); });
            groups.finish(); var result = digest.finish();
            if (actual != null) actual.finish(); base.finish(); return result;
        }
    }
    private static ConversionReport check(Binding binding, Path selected, Path baseline, DataDigest.Result source, ConversionOptions options) throws IOException {
        var plan = binding.plan();
        var inspection = FileInspection.check(selected, plan, binding.schema(), binding.selected(), binding.selectedMetadata(), options);
        FileInspection.check(baseline, plan, binding.schema(), Collections.nCopies(binding.selected().size(), BASE), binding.baselineMetadata(), options);
        for (Path file : List.of(selected, baseline)) {
            var digest = new DataDigest(plan); ParquetTableReader.scan(file, List.of(), options.maxDecodeGroupBytes(), Math.min(4L << 20, options.maxGroupBytes()), digest::accept);
            if (!digest.finish().equals(source)) throw new IOException("full decoded values/nulls/row order mismatch: " + file.getFileName());
        }
        var identity = Identity.capture(selected);
        return new ConversionReport(binding.identity().sha(), binding.planSha(), identity.sha(), source.rows(), binding.identity().bytes(),
                identity.bytes(), Files.size(baseline), plan.outputForecast() != null && plan.outputForecast().available() ? plan.outputForecast().totalBytes() : plan.selected().predicted().totalBytes(), inspection.rowGroups(), inspection.dataBytes(),
                inspection.indexBytes(), inspection.footerBytes(), inspection.encodings(), source.columnSha256(), binding.schema().parquet().toString(),
                Map.of("rowGroupRows", plan.selected().layout().rowGroupRows(), "pageBytes", plan.selected().layout().pageBytes(),
                        "dictionaryBytes", plan.selected().layout().dictionaryBytes(), "columns", binding.selected().stream().map(ParquetCandidate::toString).toList()),
                plan.outputForecast() != null && plan.outputForecast().available() ? "output-schema-and-metadata-v1" : "normalized schema; output metadata excluded");
    }
    static void scan(Path input, CsvOptions csv, ConversionOptions options, TableConsumer sink) throws IOException {
        String name = input.getFileName().toString().toLowerCase(Locale.ROOT);
        long batchBytes = Math.min(4L << 20, options.maxGroupBytes());
        if (name.endsWith(".parquet")) ParquetTableReader.scan(input, List.of(), options.maxDecodeGroupBytes(), batchBytes, sink);
        else if (name.endsWith(".orc")) OrcTableReader.scan(input, List.of(), batchBytes, sink);
        else CorpusIO.scan(input, List.of(), csv, sink);
    }
    record Identity(String sha, long bytes, Object fileKey, java.nio.file.attribute.FileTime modified) {
        static Identity capture(Path path) throws IOException {
            var before = Files.readAttributes(path, BasicFileAttributes.class);
            if (!before.isRegularFile()) throw new IOException("expected a regular file: " + path);
            var identity = RunMetadata.source(path); var attributes = Files.readAttributes(path, BasicFileAttributes.class);
            if (!attributes.isRegularFile() || before.size() != attributes.size() || !Objects.equals(before.fileKey(), attributes.fileKey())
                    || !before.lastModifiedTime().equals(attributes.lastModifiedTime())) throw new IOException("file changed while hashing: " + path);
            return new Identity(identity.get("sha256").toString(), ((Number) identity.get("bytes")).longValue(), attributes.fileKey(), attributes.lastModifiedTime());
        }
        void unchanged(Path path) throws IOException { if (!equals(capture(path))) throw new IOException("file changed during operation: " + path); }
    }
    static void remove(Path directory) throws IOException {
        try (var files = Files.walk(directory)) { for (var path : files.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path); }
    }
}
