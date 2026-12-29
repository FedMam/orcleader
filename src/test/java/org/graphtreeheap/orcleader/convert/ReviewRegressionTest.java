package org.graphtreeheap.orcleader.convert;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.*;
import org.apache.orc.Reader;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.*;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.*;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.corpus.*;
import org.graphtreeheap.orcleader.plan.*;
import org.graphtreeheap.orcleader.table.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class ReviewRegressionTest {
    @TempDir Path temp;
    private static final ParquetCandidate PLAIN = new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1);

    private PlannerConfig baselineConfig() {
        var d = PlannerConfig.defaults(temp.resolve("scratch"));
        return new PlannerConfig(d.sample(), d.maxSampleBytes(), d.layouts(), d.codecs(), d.maxGroupProbes(), 0,
                d.maxMillis(), false, null, d.tempDir());
    }
    private Path source(Table table) throws IOException {
        Path input = temp.resolve("source.parquet");
        TableFileWriter.parquet(input, table, Collections.nCopies(table.columns().size(), PLAIN), WriteLayout.defaults().get(0));
        return input;
    }
    private Reader readOrc(Path file) throws IOException {
        return OrcFile.createReader(new org.apache.hadoop.fs.Path(file.toString()), OrcFile.readerOptions(new Configuration()).useUTCTimestamp(true));
    }
    private Map<String, byte[]> metadata(Reader reader) {
        var result = new TreeMap<String, byte[]>();
        for (String key : reader.getMetadataKeys()) {
            var value = reader.getMetadataValue(key).duplicate(); byte[] bytes = new byte[value.remaining()]; value.get(bytes); result.put(key, bytes);
        }
        return result;
    }

    @Test void shrinkingBinaryBatchesFitHeapAndDoNotInvalidateDeliveredTables() throws Exception {
        Path input = temp.resolve("shrinking.parquet");
        var schema = new MessageType("data", Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).named("b"));
        var factory = new SimpleGroupFactory(schema);
        byte[] large = new byte[2 << 20], separator = new byte[(4 << 20) - 104];
        Arrays.fill(large, (byte) 'x'); Arrays.fill(separator, (byte) 'y');
        try (var writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(input.toString())).withType(schema)
                .withCompressionCodec(CompressionCodecName.SNAPPY).withDictionaryPageSize(8 << 20).withRowGroupSize(8L << 20).build()) {
            for (int k = 50; k > 0; k--) {
                for (int j = 0; j < k; j++) writer.write(factory.newGroup().append("b", Binary.fromConstantByteArray(new byte[]{1})));
                writer.write(factory.newGroup().append("b", Binary.fromConstantByteArray(large)));
                writer.write(factory.newGroup().append("b", Binary.fromConstantByteArray(separator)));
            }
        }
        Path orc = temp.resolve("shrinking.orc");
        var directZstd = OrcConfiguration.defaults().stream().filter(c -> c.codec() == CompressionKind.ZSTD && c.stripeBytes() == 65536
                && c.dictionaryThreshold() == 0 && c.encodingStrategy() == OrcFile.EncodingStrategy.SPEED).findFirst().orElseThrow();
        try (var writer = new OrcStream(orc, TypeDescription.fromString("struct<b:binary>"), directZstd, Map.of())) {
            ParquetTableReader.scan(input, List.of(), 128L << 20, 4L << 20, writer::accept);
        }
        for (Path file : List.of(input, orc)) {
            Path log = temp.resolve(file.getFileName() + ".log");
            Process child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx96m",
                    "-cp", System.getProperty("java.class.path"), HeapScan.class.getName(), file.toString())
                    .redirectErrorStream(true).redirectOutput(log.toFile()).start();
            try {
                assertTrue(child.waitFor(60, TimeUnit.SECONDS), "heap scan timed out");
                assertEquals(0, child.exitValue(), () -> readLog(log));
                assertTrue(readLog(log).contains("rows=1375"));
            } finally { child.destroyForcibly(); }
        }
    }
    private static String readLog(Path path) {
        try { return Files.readString(path); } catch (IOException e) { throw new UncheckedIOException(e); }
    }
    public static class HeapScan {
        public static void main(String[] args) throws Exception {
            long[] rows = {0}; Table[] first = {null};
            TableConsumer sink = batch -> {
                assertTrue(batch.columns().stream().mapToLong(Column::retainedBytes).sum() <= 4L << 20);
                if (first[0] == null) first[0] = batch;
                rows[0] += batch.rowCount();
            };
            Path input = Path.of(args[0]);
            if (input.toString().endsWith(".orc")) OrcTableReader.scan(input, List.of(), 4L << 20, sink);
            else ParquetTableReader.scan(input, List.of(), 128L << 20, 4L << 20, sink);
            var column = first[0].columns().get(0);
            assertEquals(51, column.size()); assertArrayEquals(new byte[]{1}, column.bytesValue(0));
            assertEquals(2 << 20, column.bytesValue(50).length); assertEquals('x', column.bytesValue(50)[0]);
            System.out.println("rows=" + rows[0]);
        }
    }

    @Test void parquetVerificationRejectsForgedFooterForV1AndV2Pages() throws Exception {
        int[] values = new int[128]; Arrays.setAll(values, i -> i);
        var table = Table.of(List.of(Column.ints("id", ColumnType.int32(), values, new BitSet())));
        Path input = source(table), saved = temp.resolve("plan.json");
        var plan = new ParquetPlanner(baselineConfig()).run(input, null); PlanIO.write(plan, saved);
        Path valid = temp.resolve("valid.parquet"); ParquetConversion.convert(saved, null, valid, ConversionOptions.defaults());
        org.apache.parquet.hadoop.metadata.FileMetaData original;
        try (var reader = ParquetFileReader.open(HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(valid.toString()), new Configuration()))) {
            original = reader.getFooter().getFileMetaData();
        }
        // RowGroupStream exercises V1. ExampleParquetWriter V2 below supplies an independent writer.
        for (int version : List.of(1, 2)) for (boolean forgeStatistics : List.of(false, true)) {
            Path fake = temp.resolve("fake-" + version + "-" + forgeStatistics + ".parquet");
            if (version == 1) {
                try (var writer = new RowGroupStream(fake, original.getSchema(), List.of(new ParquetCandidate(Encoding.DELTA_BINARY_PACKED,
                        CompressionCodecName.UNCOMPRESSED, -1)), plan.selected().layout(), original.getKeyValueMetaData())) {
                    writer.group(table); writer.finish();
                }
            } else {
                try (var writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(fake.toString())).withType(original.getSchema())
                        .withExtraMetaData(original.getKeyValueMetaData()).withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                        .withDictionaryEncoding(false).withWriterVersion(org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_2_0).build()) {
                    var factory = new SimpleGroupFactory(original.getSchema());
                    for (int value : values) writer.write(factory.newGroup().append("id", value));
                }
            }
            {
                var footer = FileInspection.readFooter(fake);
                footer.setKey_value_metadata(FileInspection.readFooter(valid).getKey_value_metadata());
                if (forgeStatistics) for (var group : footer.getRow_groups()) for (var chunk : group.getColumns()) {
                    chunk.getMeta_data().setEncodings(List.of(org.apache.parquet.format.Encoding.PLAIN, org.apache.parquet.format.Encoding.RLE));
                    for (var stat : chunk.getMeta_data().getEncoding_stats()) if (stat.getPage_type() != org.apache.parquet.format.PageType.DICTIONARY_PAGE) {
                        stat.setEncoding(org.apache.parquet.format.Encoding.PLAIN);
                    }
                }
                rewriteFooter(fake, footer);
            }
            assertEquals(table.columns(), OracleInput.read(fake, null, 128, 1 << 20).columns());
            var failure = assertThrows(IOException.class, () -> ParquetConversion.verify(saved, null, fake, ConversionOptions.defaults()));
            assertTrue(failure.getMessage().contains("data-page encoding"), "V" + version + " forged=" + forgeStatistics + ": " + failure);
        }
    }

    @Test void parquetVerificationRejectsIncorrectStatisticsEvenWhenActualEncodingMatchesPlan() throws Exception {
        Path input = source(Table.of(List.of(Column.ints("id", ColumnType.int32(), new int[]{1, 2, 3}, new BitSet()))));
        Path saved = temp.resolve("plan.json"), out = temp.resolve("out.parquet");
        PlanIO.write(new ParquetPlanner(baselineConfig()).run(input, null), saved);
        ParquetConversion.convert(saved, null, out, ConversionOptions.defaults());
        var footer = FileInspection.readFooter(out);
        for (var group : footer.getRow_groups()) for (var chunk : group.getColumns()) for (var stat : chunk.getMeta_data().getEncoding_stats()) {
            stat.setEncoding(org.apache.parquet.format.Encoding.DELTA_BINARY_PACKED);
        }
        rewriteFooter(out, footer);
        var failure = assertThrows(IOException.class, () -> ParquetConversion.verify(saved, null, out, ConversionOptions.defaults()));
        assertTrue(failure.getMessage().contains("page headers disagree"), failure.toString());
    }

    @Test void parquetVerificationAcceptsV2PageHeadersAndReportsTheirEncoding() throws Exception {
        int[] values = new int[128]; Arrays.setAll(values, i -> i);
        Path input = source(Table.of(List.of(Column.ints("id", ColumnType.int32(), values, new BitSet()))));
        var plan = new ParquetPlanner(PlannerConfig.defaults(temp.resolve("scratch"))).run(input, null);
        assertEquals(Encoding.DELTA_BINARY_PACKED, plan.selected().columns().get(0).selected().encoding());
        Path saved = temp.resolve("plan.json"), valid = temp.resolve("valid.parquet"), v2 = temp.resolve("v2.parquet");
        PlanIO.write(plan, saved); ParquetConversion.convert(saved, null, valid, ConversionOptions.defaults());
        var schema = ConversionSchema.admit(input, plan, ConversionOptions.defaults()).parquet();
        var footer = FileInspection.readFooter(valid);
        var metadata = new org.apache.parquet.format.converter.ParquetMetadataConverter().fromParquetMetadata(footer).getFileMetaData().getKeyValueMetaData();
        try (var writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(v2.toString())).withType(schema)
                .withExtraMetaData(metadata).withCompressionCodec(plan.selected().columns().get(0).selected().codec()).withDictionaryEncoding(false)
                .withWriterVersion(org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_2_0).build()) {
            var factory = new SimpleGroupFactory(schema);
            for (int value : values) writer.write(factory.newGroup().append("id", value));
        }
        var v2Footer = FileInspection.readFooter(v2); v2Footer.setKey_value_metadata(footer.getKey_value_metadata()); rewriteFooter(v2, v2Footer);
        assertTrue(v2Footer.getRow_groups().get(0).getColumns().get(0).getMeta_data().getEncoding_stats().stream()
                .anyMatch(stat -> stat.getPage_type() == org.apache.parquet.format.PageType.DATA_PAGE_V2));
        assertEquals(List.of(List.of("DELTA_BINARY_PACKED")), ParquetConversion.verify(saved, null, v2, ConversionOptions.defaults()).actualEncodings());
    }

    private static void rewriteFooter(Path file, org.apache.parquet.format.FileMetaData footer) throws IOException {
        byte[] bytes = Files.readAllBytes(file); int size = FileInspection.footerSize(file);
        var encoded = new ByteArrayOutputStream(); org.apache.parquet.format.Util.writeFileMetaData(footer, encoded);
        var rewritten = new ByteArrayOutputStream(); rewritten.write(bytes, 0, bytes.length - size - 8); rewritten.write(encoded.toByteArray());
        rewritten.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(encoded.size()).array()); rewritten.write(new byte[]{'P', 'A', 'R', '1'});
        Files.write(file, rewritten.toByteArray()); Files.deleteIfExists(file.resolveSibling("." + file.getFileName() + ".crc"));
    }

    @Test void failedOrcWritersReleaseFileDescriptorsWithoutGarbageCollection() throws Exception {
        var operatingSystem = java.lang.management.ManagementFactory.getOperatingSystemMXBean();
        org.junit.jupiter.api.Assumptions.assumeTrue(operatingSystem instanceof com.sun.management.UnixOperatingSystemMXBean);
        var bean = (com.sun.management.UnixOperatingSystemMXBean) operatingSystem;
        byte[][] values = new byte[15000][]; byte[] value = new byte[256]; Arrays.fill(value, (byte) 'x'); Arrays.fill(values, value);
        var table = Table.of(List.of(Column.binaries("s", ColumnType.string(), values, new BitSet())));
        var retained = new ArrayList<OrcStream>();
        long before = 0;
        for (int i = 0; i < 23; i++) {
            if (i == 3) before = bean.getOpenFileDescriptorCount();
            var writer = new OrcStream(temp.resolve("failed-" + i + ".orc"), TypeDescription.fromString("struct<s:string>"),
                    OrcConfiguration.defaults().get(0), Map.of(), 1);
            retained.add(writer);
            var failure = assertThrows(IOException.class, () -> { try (writer) { writer.accept(table); } });
            assertTrue(failure.getMessage().contains("cardinality"), failure.toString());
        }
        assertEquals(before, bean.getOpenFileDescriptorCount()); assertEquals(23, retained.size());
    }

    @Test void avroBinaryDecimalMapsToOrcWithoutApplyingParquetNormalizationGuard() throws Exception {
        Path input = temp.resolve("decimal.parquet");
        var schema = new MessageType("avro", Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.decimalType(2, 9)).named("amount"));
        String avro = "{\"type\":\"record\",\"name\":\"avro\",\"fields\":[{\"name\":\"amount\",\"type\":[\"null\",{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":9,\"scale\":2}],\"default\":null}]}";
        try (var writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(input.toString())).withType(schema)
                .withExtraMetaData(Map.of("parquet.avro.schema", avro)).build()) {
            var factory = new SimpleGroupFactory(schema);
            writer.write(factory.newGroup().append("amount", Binary.fromConstantByteArray(new byte[]{125})));
            writer.write(factory.newGroup()); writer.write(factory.newGroup().append("amount", Binary.fromConstantByteArray(new byte[]{-125})));
        }
        Path saved = temp.resolve("orc-plan.json"), out = temp.resolve("decimal.orc");
        var plan = new OrcPlanner(baselineConfig()).run(input); OrcPlanIO.write(plan, saved);
        assertEquals("output-schema-and-metadata-v1", plan.evidence().scope());
        OrcConversion.convert(saved, null, out, ConversionOptions.defaults()); OrcConversion.verify(saved, null, out, ConversionOptions.defaults());
        assertEquals(OracleInput.read(input, null, 3, 1 << 20).columns(), OracleInput.read(out, null, 3, 1 << 20).columns());
        try (var reader = readOrc(out)) {
            assertEquals("struct<amount:decimal(9,2)>", reader.getSchema().toString());
            String key = "orcleader.parquet.user." + Base64.getUrlEncoder().withoutPadding().encodeToString("parquet.avro.schema".getBytes(StandardCharsets.UTF_8));
            byte[] expected = ("\u0001" + avro).getBytes(StandardCharsets.UTF_8);
            assertEquals(ByteBuffer.wrap(expected), reader.getMetadataValue(key));
        }
        var parquet = new ParquetPlanner(baselineConfig()).run(input, null);
        Path pqSaved = temp.resolve("parquet-plan.json"); PlanIO.write(parquet, pqSaved);
        assertTrue(assertThrows(IOException.class, () -> ParquetConversion.convert(pqSaved, null, temp.resolve("decimal-output.parquet"),
                ConversionOptions.defaults())).getMessage().contains("Avro"));
    }

    @Test void productionRankingCanPreferBaselineOverNormalizedWinner() throws Exception {
        var random = new Random(7); for (int i = 0; i < 12; i++) random.nextInt(8);
        int[] values = new int[8]; Arrays.setAll(values, i -> random.nextInt(8));
        Path input = source(Table.of(List.of(Column.ints("id", ColumnType.int32(), values, new BitSet()))));
        var plan = new ParquetPlanner(PlannerConfig.defaults(temp.resolve("scratch"))).run(input, null);
        assertEquals(PLAIN, plan.selected().columns().get(0).selected());
        assertTrue(plan.selected().columns().get(0).alternatives().stream().anyMatch(a -> a.fileBytesWithChoice() != null
                && a.fileBytesWithChoice() < plan.selected().baseline().totalBytes()));
        assertTrue(plan.selected().warnings().stream().anyMatch(w -> w.startsWith("production-rerank:")));
        Path saved = temp.resolve("reranked.json"), out = temp.resolve("reranked.parquet"); PlanIO.write(plan, saved);
        assertEquals(plan, PlanIO.read(saved));
        var report = ParquetConversion.convert(saved, null, out, ConversionOptions.defaults());
        assertEquals(report.baselineBytes(), report.fileBytes()); assertEquals(report.fileBytes(), report.predictedBytes());
    }

    @Test void orcVerificationRejectsDictionaryWhenPlanDisablesIt() throws Exception {
        byte[][] values = new byte[2048][]; Arrays.setAll(values, i -> ("value-" + i % 2).getBytes(StandardCharsets.UTF_8));
        var table = Table.of(List.of(Column.binaries("s", ColumnType.string(), values, new BitSet())));
        Path input = source(table), saved = temp.resolve("no-dictionary.json"), valid = temp.resolve("direct.orc"), fake = temp.resolve("dictionary.orc");
        var plan = new OrcPlanner(baselineConfig()).run(input); OrcPlanIO.write(plan, saved);
        OrcConversion.convert(saved, null, valid, ConversionOptions.defaults());
        assertEquals(0, plan.selected().configuration().dictionaryThreshold());
        try (var reader = readOrc(valid)) {
            var choice = plan.selected().configuration();
            var dictionary = new OrcConfiguration(choice.codec(), choice.encodingStrategy(), choice.compressionStrategy(), .8,
                    choice.stripeBytes(), choice.compressionBlockBytes(), choice.rowIndexStride());
            try (var writer = new OrcStream(fake, reader.getSchema(), dictionary, metadata(reader))) { writer.accept(table); }
        }
        assertEquals(table.columns(), OracleInput.read(fake, null, values.length, 1 << 20).columns());
        assertTrue(OrcInspection.read(fake, 128L << 20, 16384).encodings().get(0).stream().anyMatch(e -> e.startsWith("DICTIONARY")));
        var failure = assertThrows(IOException.class, () -> OrcConversion.verify(saved, null, fake, ConversionOptions.defaults()));
        assertTrue(failure.getMessage().contains("dictionary encoding"), failure.toString());
    }
}
