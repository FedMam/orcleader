package org.graphtreeheap.orcleader.convert;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.*;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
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

class OrcConversionTest {
    @TempDir Path temp;
    private Path source(int rows) throws Exception {
        int[] values = new int[rows]; Arrays.setAll(values, i -> i);
        Path input = temp.resolve("source.parquet");
        TableFileWriter.parquet(input, Table.of(List.of(Column.ints("id", ColumnType.int32(), values, new BitSet()))),
                List.of(new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1)), WriteLayout.defaults().get(0));
        return input;
    }
    private Path plan(Path source) throws Exception {
        var result = new OrcPlanner(PlannerConfig.defaults(temp.resolve("tmp"))).run(source);
        Path saved = temp.resolve("plan.json"); OrcPlanIO.write(result, saved); return saved;
    }
    private Reader read(Path file) throws Exception {
        return OrcFile.createReader(new org.apache.hadoop.fs.Path(file.toString()), OrcFile.readerOptions(new Configuration()).useUTCTimestamp(true));
    }
    private void clean() throws Exception {
        try (var files = Files.list(temp)) { assertTrue(files.noneMatch(f -> f.getFileName().toString().startsWith(".orcleader-"))); }
    }
    @Test void streamsFullSourceAndStandaloneVerificationMatches() throws Exception {
        var input = source(20000); var before = RunMetadata.source(input); var plan = plan(input); Path out = temp.resolve("out.orc");
        var report = OrcConversion.convert(plan, null, out, ConversionOptions.defaults());
        assertEquals(report, OrcConversion.verify(plan, null, out, ConversionOptions.defaults()));
        assertEquals(20000L, report.get("rows")); assertEquals(Files.size(out), report.get("fileBytes")); assertEquals(before, RunMetadata.source(input));
        long sum = 0; for (String key : List.of("dataBytes", "indexBytes", "stripeFooterBytes", "tailBytes", "framingBytes")) sum += ((Number) report.get(key)).longValue();
        assertEquals(Files.size(out), sum); clean();
    }
    @Test void fullSampleExhaustiveSearchMeasuresAllJointConfigurations() throws Exception {
        Path saved = plan(source(128)); var p = OrcPlanIO.read(saved);
        assertTrue(p.searchComplete()); assertEquals(48, p.trials().size()); assertTrue(p.sampling().completeInput());
        assertEquals(p.selected().probeBytes(), p.selected().predictedBytes());
        assertTrue(OrcPlanIO.explain(p).contains("one file-wide"));
        assertEquals(p, OrcPlanIO.read(saved));
    }
    @Test void budgetKeepsMandatoryBaselineAndNeverClaimsCompleteSearch() throws Exception {
        var d = PlannerConfig.defaults(temp.resolve("tmp"));
        var config = new PlannerConfig(d.sample(), d.maxSampleBytes(), d.layouts(), d.codecs(), d.maxGroupProbes(), 0, d.maxMillis(), false, null, d.tempDir());
        var p = new OrcPlanner(config).run(source(128));
        assertEquals(1, p.trials().size()); assertFalse(p.searchComplete()); assertEquals(p.selected().configuration().baseline(), p.selected().configuration());
    }
    @Test void distantWindowsRemainSeparateProbes() throws Exception {
        var d = PlannerConfig.defaults(temp.resolve("tmp"));
        var config = new PlannerConfig(new org.graphtreeheap.orcleader.corpus.SampleSpec(512, 4), d.maxSampleBytes(), d.layouts(), d.codecs(), 4, 0, d.maxMillis(), false, null, d.tempDir());
        var p = new OrcPlanner(config).run(source(20000));
        assertFalse(p.sampling().completeInput()); assertEquals(4, p.selected().probeStripes());
        assertTrue(p.warnings().stream().anyMatch(w -> w.contains("separate source windows")));
    }
    @Test void refusesExistingAliasesAndCleansTemporaryFiles() throws Exception {
        Path input = source(128), saved = plan(input); var before = RunMetadata.source(input);
        for (String kind : List.of("file", "hard", "symbolic", "dangling")) {
            Path out = temp.resolve(kind + ".orc");
            switch (kind) {
                case "file" -> Files.writeString(out, "keep");
                case "hard" -> Files.createLink(out, input);
                case "symbolic" -> Files.createSymbolicLink(out, input);
                case "dangling" -> Files.createSymbolicLink(out, temp.resolve("absent"));
            }
            assertThrows(IOException.class, () -> OrcConversion.convert(saved, null, out, ConversionOptions.defaults()));
        }
        assertEquals(before, RunMetadata.source(input)); clean();
    }
    @Test void rejectsChangedSourceAndRuntimeVersion() throws Exception {
        Path input = source(128), saved = plan(input);
        var changed = temp.resolve("changed.parquet"); Files.copy(input, changed); Files.write(changed, new byte[]{1}, StandardOpenOption.APPEND);
        assertThrows(IOException.class, () -> OrcConversion.convert(saved, changed, temp.resolve("a.orc"), ConversionOptions.defaults()));
        var json = org.graphtreeheap.orcleader.plan.PlanIO.readJson(saved);
        ((com.fasterxml.jackson.databind.node.ObjectNode) json.path("versions")).put("orc", "0");
        Files.writeString(saved, json.toString());
        assertTrue(assertThrows(IOException.class, () -> OrcConversion.convert(saved, null, temp.resolve("b.orc"), ConversionOptions.defaults())).getMessage().contains("version")); clean();
    }
    @Test void verifiesValuesEvenWithCorrectSchemaAndReceipt() throws Exception {
        Path input = source(128), saved = plan(input), out = temp.resolve("out.orc"), fake = temp.resolve("fake.orc");
        OrcConversion.convert(saved, null, out, ConversionOptions.defaults());
        TypeDescription schema; var metadata = new TreeMap<String, byte[]>();
        try (var r = read(out)) { schema = r.getSchema().clone(); for (String key : r.getMetadataKeys()) { var buffer = r.getMetadataValue(key); byte[] bytes = new byte[buffer.remaining()]; buffer.get(bytes); metadata.put(key, bytes); } }
        int[] values = new int[128]; Arrays.setAll(values, i -> 127 - i);
        try (var w = new OrcStream(fake, schema, OrcPlanIO.read(saved).selected().configuration(), metadata)) {
            w.accept(Table.of(List.of(Column.ints("id", ColumnType.int32(), values, new BitSet()))));
        }
        assertTrue(assertThrows(IOException.class, () -> OrcConversion.verify(saved, null, fake, ConversionOptions.defaults())).getMessage().contains("values"));
    }
    @Test void preservesNativeTypesBinaryMetadataAndReceiptCollision() throws Exception {
        Path input = temp.resolve("native.orc"); var schema = TypeDescription.fromString("struct<tiny:tinyint,local:timestamp,instant:timestamp with local time zone>");
        var table = Table.of(List.of(Column.ints("tiny", ColumnType.int32(), new int[]{-128, 127}, new BitSet()),
                Column.longs("local", ColumnType.timestampMicros(), new long[]{-1, -999999}, new BitSet()),
                Column.longs("instant", ColumnType.timestampMicros(), new long[]{-1000001, 1234567}, new BitSet())));
        try (var w = new OrcStream(input, schema, OrcConfiguration.defaults().get(0), Map.of("orcleader.conversion.orc.v1", new byte[]{0, -1, 42},
                org.graphtreeheap.orcleader.corpus.OrcTableReader.TIMESTAMP_UNIT_KEY + ".local", "MiCrOs".getBytes(java.nio.charset.StandardCharsets.UTF_8)))) { w.accept(table); }
        Path saved = plan(input), out = temp.resolve("native-output.orc"); OrcConversion.convert(saved, null, out, ConversionOptions.defaults());
        try (var r = read(out)) { assertEquals(schema, r.getSchema()); assertEquals(java.nio.ByteBuffer.wrap(new byte[]{0, -1, 42}), r.getMetadataValue("orcleader.conversion.orc.v1")); assertTrue(r.hasMetadataValue("orcleader.conversion.orc.v1.1"));
            assertEquals(java.nio.ByteBuffer.wrap("MiCrOs".getBytes(java.nio.charset.StandardCharsets.UTF_8)), r.getMetadataValue(org.graphtreeheap.orcleader.corpus.OrcTableReader.TIMESTAMP_UNIT_KEY + ".local")); }
        OrcConversion.verify(saved, null, out, ConversionOptions.defaults());
    }
    @Test void rejectsRequiredFieldIdsUnsignedAndOtherUnrepresentableSemantics() throws Exception {
        for (var field : List.of(Types.required(PrimitiveType.PrimitiveTypeName.INT32).named("x"),
                Types.optional(PrimitiveType.PrimitiveTypeName.INT32).id(7).named("x"),
                Types.optional(PrimitiveType.PrimitiveTypeName.INT32).as(LogicalTypeAnnotation.intType(32, false)).named("x"))) {
            Path input = temp.resolve("semantic.parquet"); Files.deleteIfExists(input);
            var schema = new MessageType("original", field); var factory = new SimpleGroupFactory(schema);
            try (var w = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(input.toString())).withType(schema).build()) { w.write(factory.newGroup().append("x", 1)); }
            Path saved = plan(input), out = temp.resolve("denied.orc");
            assertThrows(IOException.class, () -> OrcConversion.convert(saved, null, out, ConversionOptions.defaults())); assertFalse(Files.exists(out)); clean();
        }
    }
    @Test void requiresExplicitRepresentableCsvSchemaAndPreservesTokens() throws Exception {
        Path input = temp.resolve("tokens.csv"); Files.writeString(input, "id,empty\n001,\n01,x\n");
        Path saved = plan(input), schema = temp.resolve("csv-schema.json"), out = temp.resolve("csv.orc");
        assertThrows(IOException.class, () -> OrcConversion.convert(saved, null, out, ConversionOptions.defaults()));
        Files.writeString(schema, "{\"fields\":[{\"name\":\"id\",\"type\":\"STRING\",\"nullable\":true},{\"name\":\"empty\",\"type\":\"STRING\",\"nullable\":true}]}");
        var options = new ConversionOptions(64L << 20, 128L << 20, 16384, schema);
        OrcConversion.convert(saved, null, out, options); OrcConversion.verify(saved, null, out, options);
    }
    @Test void limitsFailWithoutPublishingAndMalformedPlansAreRejected() throws Exception {
        Path saved = plan(source(128)), out = temp.resolve("limited.orc");
        assertThrows(IOException.class, () -> OrcConversion.convert(saved, null, out, new ConversionOptions(4096, 4096, 1, null)));
        assertFalse(Files.exists(out)); clean();
        String json = Files.readString(saved); Files.writeString(saved, json.replace("\"predictedBytes\" : ", "\"predictedBytes\" : -"));
        assertThrows(IOException.class, () -> OrcPlanIO.read(saved));
    }
    @Test void bothCrossFormatDirectionsRoundTrip() throws Exception {
        Path original = source(128), orcPlan = plan(original), orc = temp.resolve("cross.orc");
        OrcConversion.convert(orcPlan, null, orc, ConversionOptions.defaults());
        var pqPlan = new ParquetPlanner(PlannerConfig.defaults(temp.resolve("pq-tmp"))).run(orc, null);
        Path saved = temp.resolve("pq-plan.json"), pq = temp.resolve("cross.parquet"); PlanIO.write(pqPlan, saved);
        ParquetConversion.convert(saved, null, pq, ConversionOptions.defaults()); ParquetConversion.verify(saved, null, pq, ConversionOptions.defaults());
        assertEquals(OracleInput.read(original, null, 128, 1 << 20).columns(), OracleInput.read(pq, null, 128, 1 << 20).columns());
    }
    @Test void preservesDatesAndTimestampsBeforeGregorianReform() throws Exception {
        long day = java.time.LocalDate.of(1500, 3, 1).toEpochDay();
        var table = Table.of(List.of(Column.ints("day", ColumnType.date(), new int[]{(int) day, -1, 0}, new BitSet()),
                Column.longs("time", ColumnType.timestampMicros(), new long[]{day * 86400000000L, -1, 1}, new BitSet())));
        Path input = temp.resolve("calendar.parquet");
        TableFileWriter.parquet(input, table, Collections.nCopies(2, new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1)), WriteLayout.defaults().get(0));
        Path saved = plan(input), out = temp.resolve("calendar.orc"); OrcConversion.convert(saved, null, out, ConversionOptions.defaults());
        assertEquals(table.columns(), OracleInput.read(out, null, 3, 1 << 20).columns());
        // Arrow ORC materializes nanoseconds and overflows before 1677. Check the native API directly.
        try (var reader = OrcFile.createReader(new org.apache.hadoop.fs.Path(out.toString()),
                OrcFile.readerOptions(new Configuration()).useUTCTimestamp(true).convertToProlepticGregorian(true));
             var rows = reader.rows()) {
            var batch = reader.getSchema().createRowBatch(); assertTrue(rows.nextBatch(batch));
            var dates = (org.apache.hadoop.hive.ql.exec.vector.LongColumnVector) batch.cols[0];
            var timestamps = (org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector) batch.cols[1];
            assertEquals(day, dates.vector[0]); assertEquals(day * 86400000L, timestamps.time[0]); assertEquals(0, timestamps.nanos[0]);
        }
    }
    @Test void boundsTheRawTailBeforeNativeReaderAllocation() throws Exception {
        byte[] ps = OrcProto.PostScript.newBuilder().setFooterLength(65L << 20).setMetadataLength(0).setMagic("ORC").build().toByteArray();
        Path file = temp.resolve("bad-tail.orc"); var bytes = new java.io.ByteArrayOutputStream();
        bytes.write(new byte[]{'O', 'R', 'C'}); bytes.write(ps); bytes.write(ps.length); Files.write(file, bytes.toByteArray());
        assertTrue(assertThrows(IOException.class, () -> OrcInspection.checkTail(file)).getMessage().contains("limit"));
    }
    @Test void stopsExcessiveStripeCardinalityBeforeWritingTheFooter() throws Exception {
        var schema = TypeDescription.fromString("struct<s:string>"); byte[][] values = new byte[20000][];
        var random = new Random(7); for (int i = 0; i < values.length; i++) { values[i] = new byte[256]; random.nextBytes(values[i]); }
        Path file = temp.resolve("limited-stripes.orc");
        assertThrows(IOException.class, () -> { try (var writer = new OrcStream(file, schema, OrcConfiguration.defaults().get(0), Map.of(), 1)) {
            writer.accept(Table.of(List.of(Column.binaries("s", ColumnType.string(), values, new BitSet()))));
        } });
    }

    @Test void outputDoesNotDependOnSourceBatchBoundaries() throws Exception {
        byte[][] values = new byte[12000][]; Arrays.setAll(values, i -> ("row-" + i % 91).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var column = Column.binaries("s", ColumnType.string(), values, new BitSet());
        var schema = TypeDescription.fromString("struct<s:string>"); var choice = OrcConfiguration.defaults().get(6);
        Path whole = temp.resolve("whole.orc"), split = temp.resolve("split.orc");
        try (var writer = new OrcStream(whole, schema, choice, Map.of())) { writer.accept(Table.of(List.of(column))); }
        try (var writer = new OrcStream(split, schema, choice, Map.of())) {
            for (int offset = 0; offset < column.size(); offset += 37) writer.accept(Table.of(List.of(column.slice(offset, Math.min(offset + 37, column.size())))));
        }
        assertArrayEquals(Files.readAllBytes(whole), Files.readAllBytes(split));
    }
    @Test void baselineOnlyPlanDoesNotClaimSavingsWhenFilesHaveEqualSize() throws Exception {
        var d = PlannerConfig.defaults(temp.resolve("tmp")); var config = new PlannerConfig(d.sample(), d.maxSampleBytes(), d.layouts(), d.codecs(), 4, 0, d.maxMillis(), false, null, d.tempDir());
        Path input = source(128), saved = temp.resolve("baseline-plan.json"), out = temp.resolve("baseline.orc");
        OrcPlanIO.write(new OrcPlanner(config).run(input), saved);
        var report = OrcConversion.convert(saved, null, out, ConversionOptions.defaults());
        assertEquals(report.get("baselineBytes"), report.get("fileBytes")); assertEquals(false, report.get("reducedVsBaseline"));
    }

    @Test void refusesUnmappedTypeAttributesBeforeEitherOutputFormat() throws Exception {
        Path input = temp.resolve("attributes.orc"); var schema = TypeDescription.fromString("struct<id:int>");
        schema.getChildren().get(0).setAttribute("iceberg.id", "17");
        try (var writer = new OrcStream(input, schema, OrcConfiguration.defaults().get(0), Map.of())) {
            writer.accept(Table.of(List.of(Column.ints("id", ColumnType.int32(), new int[]{1}, new BitSet()))));
        }
        Path saved = plan(input), out = temp.resolve("attributes-output.orc");
        assertTrue(assertThrows(IOException.class, () -> OrcConversion.convert(saved, null, out, ConversionOptions.defaults())).getMessage().contains("attributes"));
        var pq = new ParquetPlanner(PlannerConfig.defaults(temp.resolve("pq-tmp"))).run(input, null);
        Path pqPlan = temp.resolve("pq-plan.json"); PlanIO.write(pq, pqPlan);
        assertThrows(IOException.class, () -> ParquetConversion.convert(pqPlan, null, temp.resolve("attributes-output.parquet"), ConversionOptions.defaults()));
        assertFalse(Files.exists(out)); clean();
    }

}
