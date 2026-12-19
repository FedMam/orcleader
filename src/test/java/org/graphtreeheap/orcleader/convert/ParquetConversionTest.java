package org.graphtreeheap.orcleader.convert;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.*;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.schema.*;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.plan.*;
import org.graphtreeheap.orcleader.table.*;
import org.graphtreeheap.orcleader.runtime.RunMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class ParquetConversionTest {
    @TempDir Path temp;
    private static final ParquetCandidate BASE = new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1);
    private Path source(int rows) throws Exception {
        int[] values = new int[rows]; Arrays.setAll(values, i -> i);
        Path input = temp.resolve("source.parquet");
        TableFileWriter.parquet(input, Table.of(List.of(Column.ints("id", ColumnType.int32(), values, new BitSet()))),
                List.of(BASE), new WriteLayout(64, 4096, 4096, 65536, 4096, 1000));
        return input;
    }
    private Path plan(Path source) throws Exception {
        var result = new ParquetPlanner(PlannerConfig.defaults(temp.resolve("plan-tmp"))).run(source, null);
        Path saved = temp.resolve("plan.json"); PlanIO.write(result, saved); return saved;
    }
    private org.apache.parquet.hadoop.metadata.FileMetaData footer(Path file) throws Exception {
        try (var reader = ParquetFileReader.open(HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(file.toString()), new Configuration()))) {
            return reader.getFooter().getFileMetaData();
        }
    }
    private void noPrivateFiles() throws Exception {
        try (var files = Files.list(temp)) { assertTrue(files.noneMatch(f -> f.getFileName().toString().startsWith(".orcleader-"))); }
    }
    @Test void convertsAndVerifiesMultipleGroupsAndPreservesTheOriginal() throws Exception {
        Path input = source(20000), plan = plan(input), out = temp.resolve("output.data");
        var before = RunMetadata.source(input);
        var converted = ParquetConversion.convert(plan, null, out, ConversionOptions.defaults());
        var verified = ParquetConversion.verify(plan, null, out, ConversionOptions.defaults());
        assertEquals(20000, verified.rows()); assertTrue(verified.rowGroups() > 1);
        assertEquals(converted, verified); assertTrue(converted.fileBytes() < converted.baselineBytes());
        assertEquals(before, RunMetadata.source(input)); assertEquals(Files.size(out), converted.fileBytes()); noPrivateFiles();
    }
    @Test void preservesRequiredFieldsLocalTimestampFieldIdsAndUserMetadata() throws Exception {
        Path input = temp.resolve("semantic.parquet");
        var schema = new MessageType("original", Types.required(PrimitiveType.PrimitiveTypeName.INT32).id(17).named("id"),
                Types.optional(PrimitiveType.PrimitiveTypeName.INT64).as(LogicalTypeAnnotation.timestampType(false, LogicalTypeAnnotation.TimeUnit.MICROS)).id(19).named("local"));
        var factory = new SimpleGroupFactory(schema);
        try (var writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(input.toString())).withType(schema)
                .withExtraMetaData(Map.of("owner", "example", "orcleader.conversion.v1", "user-value")).build()) {
            writer.write(factory.newGroup().append("id", 1).append("local", -1L));
            writer.write(factory.newGroup().append("id", 2));
        }
        Path plan = plan(input), out = temp.resolve("semantic-output.parquet");
        ParquetConversion.convert(plan, null, out, ConversionOptions.defaults());
        var result = footer(out);
        assertEquals(schema, result.getSchema()); assertEquals("example", result.getKeyValueMetaData().get("owner"));
        assertEquals("user-value", result.getKeyValueMetaData().get("orcleader.conversion.v1"));
        assertTrue(result.getKeyValueMetaData().containsKey("orcleader.conversion.v1.1"));
        ParquetConversion.verify(plan, null, out, ConversionOptions.defaults());
    }
    @Test void refusesExistingFilesHardlinksSymlinksAndDanglingLinksWithoutTruncation() throws Exception {
        Path input = source(128), plan = plan(input); var before = RunMetadata.source(input);
        for (String kind : List.of("existing", "hard", "symbolic", "dangling")) {
            Path out = temp.resolve(kind + ".parquet");
            switch (kind) {
                case "existing" -> Files.writeString(out, "keep me");
                case "hard" -> Files.createLink(out, input);
                case "symbolic" -> Files.createSymbolicLink(out, input);
                case "dangling" -> Files.createSymbolicLink(out, temp.resolve("missing"));
            }
            assertThrows(IOException.class, () -> ParquetConversion.convert(plan, null, out, ConversionOptions.defaults()));
            assertTrue(Files.exists(out, LinkOption.NOFOLLOW_LINKS));
            if (kind.equals("existing")) assertEquals("keep me", Files.readString(out));
        }
        assertEquals(before, RunMetadata.source(input)); noPrivateFiles();
    }
    @Test void rejectsChangedSourceAndLibraryVersionsBeforePublishing() throws Exception {
        Path input = source(128), saved = plan(input), out = temp.resolve("never.parquet");
        var json = PlanIO.readJson(saved); ((com.fasterxml.jackson.databind.node.ObjectNode) json.path("versions")).put("parquet", "incompatible");
        Path bad = temp.resolve("bad-plan.json"); Files.writeString(bad, json.toString());
        assertThrows(IOException.class, () -> ParquetConversion.convert(bad, null, out, ConversionOptions.defaults()));
        Files.write(input, new byte[]{0}, StandardOpenOption.APPEND);
        assertThrows(IOException.class, () -> ParquetConversion.convert(saved, null, out, ConversionOptions.defaults()));
        assertFalse(Files.exists(out)); noPrivateFiles();
    }
    @Test void rejectsWrongRowOrderEvenWithCorrectSchemaReceiptAndWriterSettings() throws Exception {
        Path input = source(128), saved = plan(input), out = temp.resolve("valid.parquet");
        ParquetConversion.convert(saved, null, out, ConversionOptions.defaults());
        var plan = PlanIO.read(saved); var actual = footer(out); Path corrupt = temp.resolve("reordered.parquet");
        int[] values = new int[128]; Arrays.setAll(values, i -> 127 - i);
        try (var writer = new RowGroupStream(corrupt, actual.getSchema(), plan.selected().columns().stream().map(ParquetPlan.ColumnPlan::selected).toList(),
                plan.selected().layout(), actual.getKeyValueMetaData())) {
            writer.group(Table.of(List.of(Column.ints("id", ColumnType.int32(), values, new BitSet())))); writer.finish();
        }
        var identity = RunMetadata.source(corrupt);
        assertTrue(assertThrows(IOException.class, () -> ParquetConversion.verify(saved, null, corrupt, ConversionOptions.defaults())).getMessage().contains("values/nulls/row order"));
        assertEquals(identity, RunMetadata.source(corrupt));
    }
    @Test void cleansUpFailedRowGroupWritesAndRejectsFooterBudgets() throws Exception {
        Path csv = temp.resolve("large-values.csv"); Files.writeString(csv, "value\n" + "tiny\n".repeat(1900) + ("x".repeat(4000) + "\n").repeat(100));
        Path saved = plan(csv), schema = temp.resolve("csv-schema.json"), out = temp.resolve("never.parquet");
        Files.writeString(schema, "{\"fields\":[{\"name\":\"value\",\"type\":\"STRING\",\"nullable\":true}]}");
        var limited = new ConversionOptions(65536, 128L << 20, 16384, schema);
        assertTrue(assertThrows(IOException.class, () -> ParquetConversion.convert(saved, null, out, limited)).getMessage().contains("row group"));
        assertFalse(Files.exists(out)); noPrivateFiles();
        Path input = source(10000); final Path budgetPlan = plan(input);
        assertThrows(IOException.class, () -> ParquetConversion.convert(budgetPlan, null, out, new ConversionOptions(64L << 20, 128L << 20, 1, null)));
        assertFalse(Files.exists(out));
    }
    @Test void csvRequiresAnExplicitMatchingStringSchemaAndEnforcesNullability() throws Exception {
        Path input = temp.resolve("tokens.csv"); Files.writeString(input, "id,amount\n01,0.000000001\n1,\n");
        Path saved = plan(input), out = temp.resolve("csv.parquet"), schema = temp.resolve("schema.json");
        assertThrows(IOException.class, () -> ParquetConversion.convert(saved, null, out, ConversionOptions.defaults()));
        Files.writeString(schema, "{\"fields\":[{\"name\":\"id\",\"type\":\"STRING\",\"nullable\":false},{\"name\":\"amount\",\"type\":\"STRING\",\"nullable\":false}]}");
        var options = new ConversionOptions(64L << 20, 128L << 20, 16384, schema);
        assertThrows(IllegalArgumentException.class, () -> ParquetConversion.convert(saved, null, out, options));
        assertFalse(Files.exists(out)); noPrivateFiles();
        Files.writeString(schema, Files.readString(schema).replace("\"name\":\"amount\",\"type\":\"STRING\",\"nullable\":false", "\"name\":\"amount\",\"type\":\"STRING\",\"nullable\":true"));
        var result = ParquetConversion.convert(saved, null, out, options); assertEquals(2, result.rows());
        var table = OracleInput.read(out, null, 2, 1048576); assertArrayEquals("01".getBytes(), table.columns().get(0).bytesValue(0));
        assertTrue(table.columns().get(1).isNull(1)); ParquetConversion.verify(saved, null, out, options);
    }
    @Test void explicitlyReportsWhenTheChosenPlanDoesNotSaveBytes() throws Exception {
        Path input = source(128); var d = PlannerConfig.defaults(temp.resolve("plan-tmp"));
        var baselineOnly = new PlannerConfig(d.sample(), d.maxSampleBytes(), d.layouts(), d.codecs(), d.maxGroupProbes(), 0, d.maxMillis(), false, null, d.tempDir());
        var planned = new ParquetPlanner(baselineOnly).run(input, null); Path saved = temp.resolve("baseline-plan.json"); PlanIO.write(planned, saved);
        var result = ParquetConversion.convert(saved, null, temp.resolve("baseline.parquet"), ConversionOptions.defaults());
        assertEquals(result.baselineBytes(), result.fileBytes());
        assertEquals(false, result.toMap().get("reducedVsBaseline")); assertTrue(result.summary().contains("did not reduce"));
    }
    @Test void unavailableCodecFailsItsPreflight() {
        assertThrows(IOException.class, () -> RowGroupStream.capabilities(List.of(new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.LZO, -1)), ParquetLayout.defaults().get(0)));
    }
    @Test void rejectsUnsupportedFixedBinaryBeforeCreatingAnOutput() throws Exception {
        Path input = temp.resolve("fixed.parquet");
        var schema = new MessageType("fixed", Types.optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(4).named("bytes"));
        try (var writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(input.toString())).withType(schema).build()) {
            writer.write(new SimpleGroupFactory(schema).newGroup().append("bytes", org.apache.parquet.io.api.Binary.fromConstantByteArray(new byte[]{1, 2, 3, 4})));
        }
        Path saved = plan(input), out = temp.resolve("never.parquet");
        assertTrue(assertThrows(IOException.class, () -> ParquetConversion.convert(saved, null, out, ConversionOptions.defaults())).getMessage().contains("fixed-length binary"));
        assertFalse(Files.exists(out)); noPrivateFiles();
    }
    @Test void preservesOrcLocalTimestampSemanticsNarrowIntegersAndBinaryMetadata() throws Exception {
        Path input = temp.resolve("semantic.orc");
        var type = org.apache.orc.TypeDescription.fromString("struct<ts:timestamp,small:tinyint>");
        var options = org.apache.orc.OrcFile.writerOptions(new Configuration()).setSchema(type).useUTCTimestamp(true);
        try (var writer = org.apache.orc.OrcFile.createWriter(new org.apache.hadoop.fs.Path(input.toString()), options)) {
            writer.addUserMetadata("binary", java.nio.ByteBuffer.wrap(new byte[]{0, (byte) 255}));
            var batch = type.createRowBatch(); batch.size = 2;
            var timestamps = (org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector) batch.cols[0];
            timestamps.time[0] = -1; timestamps.nanos[0] = 999999000; timestamps.time[1] = 0; timestamps.nanos[1] = 0;
            var small = (org.apache.hadoop.hive.ql.exec.vector.LongColumnVector) batch.cols[1]; small.vector[0] = -128; small.vector[1] = 127;
            writer.addRowBatch(batch);
        }
        Path saved = plan(input), out = temp.resolve("from-orc.parquet");
        ParquetConversion.convert(saved, null, out, ConversionOptions.defaults());
        var metadata = footer(out);
        assertEquals(LogicalTypeAnnotation.timestampType(false, LogicalTypeAnnotation.TimeUnit.MICROS), metadata.getSchema().getType("ts").getLogicalTypeAnnotation());
        assertEquals(LogicalTypeAnnotation.intType(8, true), metadata.getSchema().getType("small").getLogicalTypeAnnotation());
        assertEquals("AP8=", metadata.getKeyValueMetaData().get("orcleader.orc.user.YmluYXJ5"));
        ParquetConversion.verify(saved, null, out, ConversionOptions.defaults());
    }
    @Test void refusesToInvalidateAnEmbeddedAvroSchemaDuringDecimalNormalization() throws Exception {
        Path input = temp.resolve("avro-decimal.parquet");
        var schema = new MessageType("avro", Types.optional(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.decimalType(2, 9)).named("amount"));
        try (var writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(input.toString())).withType(schema)
                .withExtraMetaData(Map.of("parquet.avro.schema", "{\"type\":\"record\",\"name\":\"avro\",\"fields\":[{\"name\":\"amount\",\"type\":{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":9,\"scale\":2}}]}"))
                .build()) {
            writer.write(new SimpleGroupFactory(schema).newGroup().append("amount", org.apache.parquet.io.api.Binary.fromConstantByteArray(new byte[]{125})));
        }
        Path saved = plan(input), out = temp.resolve("never.parquet");
        assertTrue(assertThrows(IOException.class, () -> ParquetConversion.convert(saved, null, out, ConversionOptions.defaults())).getMessage().contains("Avro schema"));
        assertFalse(Files.exists(out)); noPrivateFiles();
    }
    @Test void refusesToDiscardColumnChunkUserMetadata() throws Exception {
        Path input = source(128); byte[] original = Files.readAllBytes(input);
        int footerBytes = FileInspection.footerSize(input); var metadata = FileInspection.readFooter(input);
        metadata.getRow_groups().get(0).getColumns().get(0).getMeta_data()
                .setKey_value_metadata(List.of(new org.apache.parquet.format.KeyValue("contract").setValue("keep")));
        var rewritten = new java.io.ByteArrayOutputStream(); rewritten.write(original, 0, original.length - footerBytes - 8);
        var footer = new java.io.ByteArrayOutputStream(); org.apache.parquet.format.Util.writeFileMetaData(metadata, footer);
        rewritten.write(footer.toByteArray()); rewritten.write(java.nio.ByteBuffer.allocate(4).order(java.nio.ByteOrder.LITTLE_ENDIAN).putInt(footer.size()).array());
        rewritten.write(new byte[]{'P', 'A', 'R', '1'}); Files.write(input, rewritten.toByteArray());
        Path saved = plan(input), out = temp.resolve("never.parquet");
        assertTrue(assertThrows(IOException.class, () -> ParquetConversion.convert(saved, null, out, ConversionOptions.defaults())).getMessage().contains("column-chunk user metadata"));
        assertFalse(Files.exists(out)); noPrivateFiles();
    }
    @Test void rejectsNonRegularInputsBeforeOpeningTheirContents() throws Exception {
        Path out = temp.resolve("never.parquet");
        assertTrue(assertThrows(IOException.class, () -> ParquetConversion.convert(temp, null, out, ConversionOptions.defaults())).getMessage().contains("regular file"));
        assertFalse(Files.exists(out));
    }
    @Test void missingOrcLengthStatisticsAreNotMistakenForAnEmptyStripe() throws Exception {
        var missing = org.apache.orc.OrcProto.ColumnStatistics.newBuilder().setNumberOfValues(1)
                .setStringStatistics(org.apache.orc.OrcProto.StringStatistics.newBuilder()).build();
        assertThrows(IOException.class, () -> SourceDescription.variableBytes(missing, org.apache.orc.TypeDescription.Category.STRING));
        assertEquals(0, SourceDescription.variableBytes(missing.toBuilder().setNumberOfValues(0).build(), org.apache.orc.TypeDescription.Category.STRING));
        var empty = missing.toBuilder().setStringStatistics(org.apache.orc.OrcProto.StringStatistics.newBuilder().setSum(0)).build();
        assertEquals(0, SourceDescription.variableBytes(empty, org.apache.orc.TypeDescription.Category.STRING));
    }
    @Test void boundedNativeBatchesDoNotExpandRepeatedDictionaryValuesPastTheirByteBudget() throws Exception {
        byte[] value = new byte[2 << 20]; Arrays.fill(value, (byte) 'x');
        byte[][] values = new byte[12][]; Arrays.fill(values, value);
        var table = Table.of(List.of(Column.binaries("value", ColumnType.binary(), values, new BitSet())));
        Path parquet = temp.resolve("repeated.parquet"), orc = temp.resolve("repeated.orc");
        TableFileWriter.parquet(parquet, table, List.of(new ParquetCandidate(Encoding.RLE_DICTIONARY, CompressionCodecName.SNAPPY, -1)),
                new WriteLayout(1024, 4096, 4 << 20, 65536, 4096, 1000));
        TableFileWriter.orc(orc, table, OrcColumnWriter.defaultCandidate(), WriteLayout.defaults().get(0));
        for (Path path : List.of(parquet, orc)) {
            int[] rows = {0};
            org.graphtreeheap.orcleader.corpus.TableConsumer sink = batch -> {
                assertTrue(batch.columns().stream().mapToLong(Column::retainedBytes).sum() <= 4L << 20);
                rows[0] += batch.rowCount();
            };
            if (path.equals(parquet)) org.graphtreeheap.orcleader.corpus.ParquetTableReader.scan(path, List.of(), 128L << 20, 4L << 20, sink);
            else org.graphtreeheap.orcleader.corpus.OrcTableReader.scan(path, List.of(), 4L << 20, sink);
            assertEquals(12, rows[0]);
        }
        assertThrows(IOException.class, () -> org.graphtreeheap.orcleader.corpus.ParquetTableReader.scan(parquet, List.of(), 128L << 20, 1L << 20, batch -> fail("oversized row must not be delivered")));
        assertThrows(IOException.class, () -> org.graphtreeheap.orcleader.corpus.OrcTableReader.scan(orc, List.of(), 1L << 20, batch -> fail("oversized row must not be delivered")));
    }
    @Test void nullsDoNotKeepLargeValuesFromThePreviousDecodedBatchAlive() throws Exception {
        byte[] value = new byte[2 << 20]; Arrays.fill(value, (byte) 'x');
        byte[][] values = new byte[1030][]; values[0] = value; values[1025] = value;
        BitSet nulls = new BitSet(values.length); nulls.set(0, values.length); nulls.clear(0); nulls.clear(1025);
        var table = Table.of(List.of(Column.binaries("value", ColumnType.binary(), values, nulls)));
        Path parquet = temp.resolve("sparse.parquet"), orc = temp.resolve("sparse.orc");
        TableFileWriter.parquet(parquet, table, List.of(new ParquetCandidate(Encoding.RLE_DICTIONARY, CompressionCodecName.SNAPPY, -1)),
                new WriteLayout(1024, 4096, 4 << 20, 65536, 4096, 1000));
        TableFileWriter.orc(orc, table, OrcColumnWriter.defaultCandidate(), WriteLayout.defaults().get(0));
        for (Path path : List.of(parquet, orc)) {
            int[] rows = {0}, nonnulls = {0};
            org.graphtreeheap.orcleader.corpus.TableConsumer sink = batch -> {
                assertTrue(batch.columns().stream().mapToLong(Column::retainedBytes).sum() <= 4L << 20);
                for (int r = 0; r < batch.rowCount(); r++) if (!batch.columns().get(0).isNull(r)) nonnulls[0]++;
                rows[0] += batch.rowCount();
            };
            if (path.equals(parquet)) org.graphtreeheap.orcleader.corpus.ParquetTableReader.scan(path, List.of(), 128L << 20, 4L << 20, sink);
            else org.graphtreeheap.orcleader.corpus.OrcTableReader.scan(path, List.of(), 4L << 20, sink);
            assertEquals(1030, rows[0]); assertEquals(2, nonnulls[0]);
        }
    }
    @Test void streamsAFullyMeasuredBaselineLargerThanTheHeap() throws Exception {
        Path input = temp.resolve("large.parquet"); var schema = new MessageType("large", Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("value"));
        var factory = new SimpleGroupFactory(schema); String value = "x".repeat(1024);
        try (var writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(input.toString())).withType(schema).withCompressionCodec(CompressionCodecName.SNAPPY).build()) {
            for (int i = 0; i < 120000; i++) writer.write(factory.newGroup().append("value", value));
        }
        Path saved = plan(input), out = temp.resolve("stream.parquet"), log = temp.resolve("stream.log");
        var process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx96m", "-cp", System.getProperty("java.class.path"),
                "org.graphtreeheap.orcleader.cli.Main", "convert", "--plan", saved.toString(), "--out", out.toString(), "--json")
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(process.waitFor(60, java.util.concurrent.TimeUnit.SECONDS)); assertEquals(0, process.exitValue(), Files.readString(log));
            String text = Files.readString(log); int start = text.indexOf('{');
            var report = new com.fasterxml.jackson.databind.ObjectMapper().readTree(text.substring(start));
            assertTrue(report.path("baselineBytes").asLong() > 96L << 20); assertEquals(120000, report.path("rows").asLong());
        } finally { process.destroyForcibly(); }
    }
}
