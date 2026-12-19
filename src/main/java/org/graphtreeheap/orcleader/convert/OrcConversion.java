package org.graphtreeheap.orcleader.convert;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.*;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.plan.*;
import org.graphtreeheap.orcleader.report.Json;
import org.graphtreeheap.orcleader.runtime.RunMetadata;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** Same publication and full-read protocol as Parquet, with a single native ORC configuration. */
public final class OrcConversion {
    private OrcConversion() { }
    public static Map<String, Object> convert(Path planPath, Path input, Path output, ConversionOptions options) throws IOException {
        if (Files.exists(output, LinkOption.NOFOLLOW_LINKS)) throw new IOException("output already exists: " + output);
        Binding binding = bind(planPath, input, options);
        for (Path protectedPath : Arrays.asList(binding.input(), planPath, options.csvSchema())) if (protectedPath != null
                && protectedPath.toAbsolutePath().normalize().equals(output.toAbsolutePath().normalize())) throw new IOException("output aliases protected input");
        if (output.toAbsolutePath().getFileName() == null) throw new IOException("invalid output path");
        Path parent = output.toAbsolutePath().getParent(); Files.createDirectories(parent);
        Path target = parent.toRealPath().resolve(output.getFileName());
        Path directory = Files.createTempDirectory(target.getParent(), ".orcleader-");
        try {
            Path selected = directory.resolve("selected.orc"), baseline = directory.resolve("baseline.orc");
            var source = write(binding, selected, baseline, options);
            var report = check(binding, selected, baseline, source, options);
            binding.identity().unchanged(binding.input()); Files.createLink(target, selected); return report;
        } finally { ParquetConversion.remove(directory); }
    }
    public static Map<String, Object> verify(Path planPath, Path input, Path file, ConversionOptions options) throws IOException {
        Binding binding = bind(planPath, input, options); var identity = ParquetConversion.Identity.capture(file);
        Path directory = Files.createTempDirectory("orcleader-orc-verify-");
        try {
            Path baseline = directory.resolve("baseline.orc"); var source = write(binding, null, baseline, options);
            var report = check(binding, file, baseline, source, options);
            binding.identity().unchanged(binding.input()); identity.unchanged(file); return report;
        } finally { ParquetConversion.remove(directory); }
    }
    private record Binding(OrcPlan plan, Path input, String planSha, ParquetConversion.Identity identity,
                           OrcConversionSchema schema, Map<String, byte[]> metadata, Map<String, byte[]> baselineMetadata) { }
    private static Binding bind(Path planPath, Path override, ConversionOptions options) throws IOException {
        var planIdentity = ParquetConversion.Identity.capture(planPath); var plan = OrcPlanIO.read(planPath); planIdentity.unchanged(planPath);
        Path input = override == null ? Path.of(plan.source().path()) : override;
        var identity = ParquetConversion.Identity.capture(input);
        if (!identity.sha().equals(plan.source().sha256()) || identity.bytes() != plan.source().bytes()) throw new IOException("source SHA-256/size differs from the plan");
        if (input.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".parquet")) FileInspection.footerSize(input);
        if (input.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".orc")) OrcInspection.checkTail(input);
        var schema = OrcConversionSchema.admit(input, plan, options);
        if (plan.evidence() != null && "output-schema-and-metadata-v1".equals(plan.evidence().scope()) && !schema.schema().toString().equals(plan.evidence().outputSchema())) throw new IOException("conversion schema differs from forecast");
        var choice = plan.selected().configuration();
        long minimum = 64L * plan.schema().size() + 16L * plan.schema().size();
        if (minimum > options.maxGroupBytes() || choice.stripeBytes() > options.maxGroupBytes()
                || choice.compressionBlockBytes() > options.maxGroupBytes()) throw new IOException("ORC writer settings exceed --max-group-bytes");
        var environment = RunMetadata.environment();
        for (String key : List.of("orc", "parquet", "hadoop")) if (!Objects.equals(plan.versions().get(key), environment.get(key))) throw new IOException("plan library version mismatch: " + key);
        var libraries = (Map<?, ?>) environment.get("codecLibraries");
        String codecKey = switch (choice.codec()) { case ZSTD -> "zstd"; case SNAPPY -> "snappy"; case LZ4 -> "lz4"; default -> null; };
        if (codecKey != null && !Objects.equals(plan.versions().get("codecLibraries." + codecKey), libraries.get(codecKey))) throw new IOException("plan codec version mismatch: " + codecKey);
        return new Binding(plan, input, planIdentity.sha(), identity, schema, metadata(schema, plan, planIdentity.sha(), choice),
                metadata(schema, plan, planIdentity.sha(), choice.baseline()));
    }
    static Map<String, byte[]> metadata(OrcConversionSchema schema, OrcPlan plan, String planSha, OrcConfiguration choice) {
        var result = new TreeMap<>(schema.metadata()); String key = "orcleader.conversion.orc.v1"; int n = 0;
        while (result.containsKey(key)) key = "orcleader.conversion.orc.v1." + ++n;
        var receipt = new TreeMap<String, Object>(); receipt.put("writer", "streaming-orc-v1"); receipt.put("planSha256", planSha);
        receipt.put("sourceSha256", plan.source().sha256()); receipt.put("configuration", choice.label());
        result.put(key, Json.compact(receipt).getBytes(StandardCharsets.UTF_8)); return Collections.unmodifiableMap(result);
    }
    private static DataDigest.Result write(Binding binding, Path selected, Path baseline, ConversionOptions options) throws IOException {
        var plan = binding.plan(); var digest = new DataDigest(plan.source(), plan.schema()); var choice = plan.selected().configuration();
        try (var actual = selected == null ? null : new OrcStream(selected, binding.schema().schema(), choice, binding.metadata(), options.maxColumnChunks(), Math.min(4L << 20, options.maxGroupBytes()), options.maxGroupBytes());
             var base = new OrcStream(baseline, binding.schema().schema(), choice.baseline(), binding.baselineMetadata(), options.maxColumnChunks(), Math.min(4L << 20, options.maxGroupBytes()), options.maxGroupBytes())) {
            ParquetConversion.scan(binding.input(), plan.source().csvOptions(), options, batch -> {
                long retained = 0; for (var column : batch.columns()) retained = Math.addExact(retained, column.retainedBytes());
                if (retained > options.maxGroupBytes()) throw new IOException("decoded batch exceeds --max-group-bytes");
                digest.accept(batch); if (actual != null) actual.accept(batch); base.accept(batch);
            });
            return digest.finish();
        }
    }
    private static OrcInspection inspect(Path path, Binding binding, OrcConfiguration choice, Map<String, byte[]> metadata, ConversionOptions options) throws IOException {
        var inspection = OrcInspection.read(path, options.maxDecodeGroupBytes(), options.maxColumnChunks());
        for (int c = 0; c < binding.plan().schema().size(); c++) {
            if (choice.dictionaryThreshold() == 0 && binding.plan().schema().get(c).type().kind() == org.graphtreeheap.orcleader.table.ColumnType.Kind.STRING
                    && inspection.encodings().get(c).stream().anyMatch(e -> e.startsWith("DICTIONARY"))) throw new IOException("ORC dictionary encoding contradicts disabled dictionary setting");
        }
        try (Reader reader = OrcFile.createReader(new org.apache.hadoop.fs.Path(path.toAbsolutePath().toString()), OrcFile.readerOptions(new Configuration()).useUTCTimestamp(true))) {
            if (!reader.getSchema().equals(binding.schema().schema()) || reader.getNumberOfRows() != binding.plan().source().rows()
                    || reader.getCompressionKind() != choice.codec() || reader.getRowIndexStride() != choice.rowIndexStride()
                    || (choice.codec() != CompressionKind.NONE && reader.getCompressionSize() != choice.compressionBlockBytes())) throw new IOException("ORC schema/layout/codec mismatch");
            if (!new HashSet<>(reader.getMetadataKeys()).equals(metadata.keySet())) throw new IOException("ORC metadata key mismatch");
            for (var entry : metadata.entrySet()) if (!reader.getMetadataValue(entry.getKey()).duplicate().equals(java.nio.ByteBuffer.wrap(entry.getValue()))) throw new IOException("ORC metadata/receipt mismatch: " + entry.getKey());
            for (var stats : reader.getStripeStatistics()) {
                long variable = 0;
                for (var field : reader.getSchema().getChildren()) if (field.getCategory() == TypeDescription.Category.STRING || field.getCategory() == TypeDescription.Category.BINARY) {
                    long bytes = SourceDescription.variableBytes(stats.getColumn(field.getId()), field.getCategory());
                    if (bytes < 0 || bytes > options.maxDecodeGroupBytes() - variable) throw new IOException("ORC decoded variable data exceeds limit"); variable += bytes;
                }
            }
        }
        return inspection;
    }
    private static Map<String, Object> check(Binding binding, Path selected, Path baseline, DataDigest.Result source, ConversionOptions options) throws IOException {
        var choice = binding.plan().selected().configuration(); var inspected = inspect(selected, binding, choice, binding.metadata(), options);
        inspect(baseline, binding, choice.baseline(), binding.baselineMetadata(), options);
        for (var file : List.of(selected, baseline)) {
            var digest = new DataDigest(binding.plan().source(), binding.plan().schema());
            org.graphtreeheap.orcleader.corpus.OrcTableReader.scan(file, List.of(), Math.min(4L << 20, options.maxGroupBytes()), digest::accept);
            if (!digest.finish().equals(source)) throw new IOException("full decoded values/nulls/row order mismatch");
        }
        var identity = ParquetConversion.Identity.capture(selected); long base = Files.size(baseline);
        var report = new LinkedHashMap<String, Object>();
        report.put("schemaVersion", 1); report.put("format", "orc"); report.put("status", "verified"); report.put("measurementScope", "full-input");
        report.put("sourceSha256", binding.identity().sha()); report.put("planSha256", binding.planSha()); report.put("outputSha256", identity.sha());
        report.put("rows", source.rows()); report.put("sourceBytes", binding.identity().bytes()); report.put("fileBytes", inspected.bytes()); report.put("baselineBytes", base);
        report.put("baseline", "NONE/SPEED/SPEED, dictionary threshold 0; same stripe/block/index/schema/metadata policy; native integer RLE remains adaptive");
        report.put("savedVsBaselineBytes", base - inspected.bytes()); report.put("reducedVsBaseline", inspected.bytes() < base);
        report.put("savedVsSourceBytes", binding.identity().bytes() - inspected.bytes()); report.put("predictedBytes", binding.plan().selected().predictedBytes());
        report.put("predictionRelativeError", Math.abs((double) binding.plan().selected().predictedBytes() - inspected.bytes()) / inspected.bytes());
        report.put("predictionScope", binding.plan().evidence() == null ? "legacy normalized schema" : binding.plan().evidence().scope());
        report.put("configuration", choice.label()); report.put("stripes", inspected.stripes()); report.put("dataBytes", inspected.dataBytes()); report.put("indexBytes", inspected.indexBytes());
        report.put("stripeFooterBytes", inspected.stripeFooterBytes()); report.put("tailBytes", inspected.tailBytes()); report.put("framingBytes", 3);
        report.put("actualDataEncodings", inspected.encodings()); report.put("columnSha256", source.columnSha256()); report.put("outputSchema", binding.schema().schema().toString());
        report.put("verification", "full decoded column SHA-256, nulls, row order, raw float bits; exact native schema/metadata; file codec, block size, row-index stride; all stripe encodings inspected");
        report.put("writerSettings", "strategies/dictionary threshold/stripe target bound by receipt; native ORC adapts encodings and stripe boundaries");
        return report;
    }
}
