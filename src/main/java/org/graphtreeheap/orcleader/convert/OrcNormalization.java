package org.graphtreeheap.orcleader.convert;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.*;
import org.graphtreeheap.orcleader.bench.OrcStream;
import org.graphtreeheap.orcleader.corpus.*;
import org.graphtreeheap.orcleader.plan.*;
import org.graphtreeheap.orcleader.report.Json;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** Explicit, lossless preprocessing; large direct streams are read in bounded native batches. */
public final class OrcNormalization {
    private OrcNormalization() { }

    public static Map<String, Object> normalize(Path input, Path output, long stripePayloadBytes, int stripeRows) throws IOException {
        if (!input.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".orc")
                || !output.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".orc")) throw new IOException("normalization requires ORC input/output");
        if (stripePayloadBytes < 1024 || stripePayloadBytes > 64L << 20 || stripeRows < 1) throw new IllegalArgumentException("invalid normalization stripe budget");
        if (Files.exists(output, LinkOption.NOFOLLOW_LINKS)) throw new IOException("output already exists");
        var identity = ParquetConversion.Identity.capture(input);
        InputAdmission.forNormalization(input, 128L << 20);
        TypeDescription schema; var metadata = new TreeMap<String, byte[]>();
        long rowCount; var fields = new ArrayList<ParquetPlan.Field>();
        try (var reader = OrcFile.createReader(new org.apache.hadoop.fs.Path(input.toAbsolutePath().toString()), OrcFile.readerOptions(new Configuration()).useUTCTimestamp(true))) {
            schema = reader.getSchema().clone(); rowCount = reader.getNumberOfRows();
            for (int i = 0; i < schema.getChildren().size(); i++) {
                var field = schema.getChildren().get(i); String name = schema.getFieldNames().get(i);
                var type = OrcTableReader.mapType(field);
                if (type.isTimestamp()) type = OrcTableReader.timestampType(reader, name);
                fields.add(new ParquetPlan.Field(name, ParquetPlan.ValueType.of(type)));
            }
            long bytes = 0;
            for (String key : reader.getMetadataKeys()) {
                var buffer = reader.getMetadataValue(key).duplicate(); bytes += buffer.remaining() + key.getBytes(StandardCharsets.UTF_8).length;
                if (bytes > 16L << 20) throw new IOException("ORC metadata exceeds normalization limit");
                byte[] value = new byte[buffer.remaining()]; buffer.get(value); metadata.put(key, value);
            }
        }
        if (rowCount < 1) throw new IOException("normalization requires a nonempty source");
        var source = new ParquetPlan.Source(input.toRealPath().toString(), identity.sha(), identity.bytes(), rowCount, schema.toString(), null);
        var first = new DataDigest(source, fields); long[] largestRow = {1};
        OrcTableReader.scan(input, List.of(), 4L << 20, batch -> {
            first.accept(batch);
            for (int row = 0; row < batch.rowCount(); row++) {
                long bytes = 0; for (var column : batch.columns()) bytes = Math.addExact(bytes, column.rowPayloadBytes(row));
                largestRow[0] = Math.max(largestRow[0], bytes);
            }
        });
        var expected = first.finish(); identity.unchanged(input);
        if (largestRow[0] > stripePayloadBytes / 2) throw new IOException("one row exceeds normalization stripe budget reserve");
        long effectiveRows = Math.min(stripeRows, Math.max(1, stripePayloadBytes / largestRow[0] / 2));
        String key = "orcleader.normalized.orc.v1"; int suffix = 0;
        while (metadata.containsKey(key)) key = "orcleader.normalized.orc.v1." + ++suffix;
        metadata.put(key, Json.compact(Map.of("sourceSha256", identity.sha(), "stripePayloadBytes", stripePayloadBytes,
                "maxStripeRows", effectiveRows)).getBytes(StandardCharsets.UTF_8));
        Path parent = output.toAbsolutePath().getParent(); Files.createDirectories(parent);
        Path target = parent.toRealPath().resolve(output.getFileName()), directory = Files.createTempDirectory(parent, ".orcleader-");
        try {
            Path file = directory.resolve("normalized.orc");
            var choice = new OrcConfiguration(CompressionKind.ZSTD, OrcFile.EncodingStrategy.SPEED, OrcFile.CompressionStrategy.SPEED, .8, 8L << 20, 262144, 1000);
            var second = new DataDigest(source, fields);
            try (var writer = new OrcStream(file, schema, choice, metadata, 16384, 4L << 20, 64L << 20, effectiveRows)) {
                OrcTableReader.scan(input, List.of(), 4L << 20, batch -> { second.accept(batch); writer.accept(batch); });
            }
            if (!expected.equals(second.finish())) throw new IOException("source values changed during normalization");
            InputAdmission.check(file, stripePayloadBytes);
            var decoded = new DataDigest(source, fields);
            OrcTableReader.scan(file, List.of(), 4L << 20, decoded::accept);
            if (!expected.equals(decoded.finish())) throw new IOException("normalization changed decoded values/nulls/order");
            try (var reader = OrcFile.createReader(new org.apache.hadoop.fs.Path(file.toString()), OrcFile.readerOptions(new Configuration()))) {
                if (!schema.equals(reader.getSchema()) || !reader.getMetadataKeys().containsAll(metadata.keySet())) throw new IOException("normalization changed schema/metadata");
                for (var entry : metadata.entrySet()) if (!reader.getMetadataValue(entry.getKey()).duplicate().equals(ByteBuffer.wrap(entry.getValue()))) throw new IOException("normalization changed user metadata");
            }
            identity.unchanged(input);
            var result = new LinkedHashMap<String, Object>(); result.put("status", "normalized"); result.put("rows", rowCount);
            result.put("sourceSha256", identity.sha()); result.put("outputSha256", org.graphtreeheap.orcleader.runtime.RunMetadata.source(file).get("sha256"));
            result.put("fileBytes", Files.size(file)); result.put("stripePayloadBytes", stripePayloadBytes); result.put("maxStripeRows", effectiveRows);
            result.put("columnSha256", expected.columnSha256()); result.put("verification", "full decoded schema/metadata, values, nulls and order");
            Files.createLink(target, file); return result;
        } finally { ParquetConversion.remove(directory); }
    }
}
