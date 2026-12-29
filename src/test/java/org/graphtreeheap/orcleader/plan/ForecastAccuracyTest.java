package org.graphtreeheap.orcleader.plan;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.*;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.schema.*;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.convert.*;
import org.graphtreeheap.orcleader.corpus.*;
import org.graphtreeheap.orcleader.table.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class ForecastAccuracyTest {
    @TempDir Path temp;
    PlannerConfig config(int rows, int windows) {
        var d = PlannerConfig.defaults(temp.resolve("tmp"));
        return new PlannerConfig(new SampleSpec(rows, windows), d.maxSampleBytes(), d.layouts(), d.codecs(), 4, 0, d.maxMillis(), false, null, d.tempDir());
    }
    Path sourceWithMetadata() throws Exception {
        Path input = temp.resolve("meta.parquet"); var schema = new MessageType("original", Types.optional(PrimitiveType.PrimitiveTypeName.INT32).id(17).named("id"));
        // Field IDs are tested by Parquet; ORC uses the same values with a representable schema below.
        writeIntegers(input, schema, true); return input;
    }
    void writeIntegers(Path file, MessageType schema, boolean metadata) throws Exception {
        var factory = new SimpleGroupFactory(schema); var builder = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(file.toString())).withType(schema);
        if (metadata) { var random = new Random(7); byte[] bytes = new byte[70000]; random.nextBytes(bytes); builder.withExtraMetaData(Map.of("payload", Base64.getEncoder().encodeToString(bytes))); }
        try (var writer = builder.build()) { for (int i = 0; i < 128; i++) writer.write(factory.newGroup().append("id", i)); }
    }
    @Test void parquetForecastIncludesProductionSchemaAndLargeUserMetadataExactly() throws Exception {
        Path input = sourceWithMetadata(), saved = temp.resolve("plan.json"), out = temp.resolve("out.parquet");
        var plan = new ParquetPlanner(config(1024, 4)).run(input, null); PlanIO.write(plan, saved);
        var report = ParquetConversion.convert(saved, null, out, ConversionOptions.defaults());
        assertTrue(plan.outputForecast().available()); assertEquals(report.fileBytes(), plan.outputForecast().totalBytes());
        assertTrue(plan.outputForecast().totalBytes() - plan.selected().predicted().totalBytes() > 90000);
        assertEquals(0, ((Number) report.toMap().get("predictionRelativeError")).doubleValue());
    }
    @Test void orcForecastMeasuresCompressedMetadataUsingTheProductionCodec() throws Exception {
        Path input = temp.resolve("source.parquet"); writeIntegers(input, new MessageType("original", Types.optional(PrimitiveType.PrimitiveTypeName.INT32).named("id")), true);
        var base = OrcConfiguration.defaults().get(0); var zstd = new OrcConfiguration(CompressionKind.ZSTD, base.encodingStrategy(), base.compressionStrategy(), 0, base.stripeBytes(), base.compressionBlockBytes(), base.rowIndexStride());
        var d = config(1024, 4); var c = new PlannerConfig(d.sample(), d.maxSampleBytes(), d.layouts(), d.codecs(), 4, 2, d.maxMillis(), false, null, d.tempDir());
        var plan = new OrcPlanner(c, List.of(base, zstd)).run(input); Path saved = temp.resolve("plan.json"), out = temp.resolve("out.orc"); OrcPlanIO.write(plan, saved);
        var report = OrcConversion.convert(saved, null, out, ConversionOptions.defaults());
        assertEquals(CompressionKind.ZSTD, plan.selected().configuration().codec()); assertEquals("output-schema-and-metadata-v1", plan.evidence().scope());
        assertTrue(Math.abs(((Number) report.get("fileBytes")).longValue() - plan.selected().predictedBytes()) < 64);
    }
    @Test void csvFinalForecastRequiresTheExplicitSchemaAtPlanningTime() throws Exception {
        Path input = temp.resolve("tokens.csv"), schema = temp.resolve("schema.json"); Files.writeString(input, "token\n001\n01\n");
        Files.writeString(schema, "{\"fields\":[{\"name\":\"token\",\"type\":\"STRING\",\"nullable\":false}]}");
        var planner = new ParquetPlanner(config(1024, 4)); assertFalse(planner.run(input, null).outputForecast().available());
        var plan = planner.run(input, null, schema); assertTrue(plan.outputForecast().available());
        Path saved = temp.resolve("plan.json"); PlanIO.write(plan, saved);
        var result = ParquetConversion.convert(saved, null, temp.resolve("csv.parquet"), new ConversionOptions(64L << 20, 128L << 20, 16384, schema));
        assertEquals(result.fileBytes(), plan.outputForecast().totalBytes());
    }
    OrcPlan.Probe probe(int region, int rows, long data, long index, boolean natural) {
        return new OrcPlan.Probe(region, 0, rows, data, index, 20, 40,
                List.of(new OrcPlan.Stripe(rows, data, index, 20, natural)), 4);
    }
    @Test void closedWindowTailsAreNotMultipliedByTheRowRatio() throws Exception {
        var p = new ArrayList<OrcPlan.Probe>(); var regions = new ArrayList<OrcPlan.Region>();
        for (int i = 0; i < 4; i++) { regions.add(new OrcPlan.Region(i * 1000, 1000)); p.add(probe(i, 100, 100, 10, false)); p.add(probe(i, 200, 100, 10, false)); }
        var estimate = OrcStripeModel.estimate(p, regions, 4000);
        assertEquals(1, estimate.stripes()); assertEquals(100, estimate.dataBytes()); assertEquals(10, estimate.indexBytes()); assertEquals(20, estimate.stripeFooterBytes());
    }
    @Test void growthSlopeSeparatesFixedAndRowDependentCosts() throws Exception {
        var e = OrcStripeModel.estimate(List.of(probe(0, 100, 300, 10, false), probe(0, 200, 500, 10, false)), List.of(new OrcPlan.Region(0, 1000)), 1000);
        assertEquals(2100, e.dataBytes()); assertEquals(10, e.indexBytes());
    }
    @Test void rareRegionsAreWeightedBySourceRows() throws Exception {
        var e = OrcStripeModel.estimate(List.of(probe(0, 100, 100, 10, true), probe(1, 100, 10000, 10, true)),
                List.of(new OrcPlan.Region(0, 9900), new OrcPlan.Region(9900, 100)), 10000);
        assertEquals(19900, e.dataBytes()); assertEquals(100, e.stripes());
    }
    @Test void stripeCallbacksDistinguishNaturalBoundariesFromClose() throws Exception {
        byte[][] values = new byte[20000][]; Arrays.fill(values, new byte[256]);
        var table = Table.of(List.of(Column.binaries("value", ColumnType.binary(), values, new BitSet())));
        var writer = new OrcStream(temp.resolve("stripes.orc"), TypeDescription.fromString("struct<value:binary>"), OrcConfiguration.defaults().get(0), Map.of());
        try (writer) { writer.accept(table); }
        assertTrue(writer.naturalStripes().contains(true)); assertFalse(writer.naturalStripes().get(writer.naturalStripes().size() - 1));
    }
    @Test void strataCoverTheSourceIncludeItsTailAndRespectTheSampleCap() throws Exception {
        Path input = temp.resolve("heter.csv"); Files.writeString(input, "s\n" + "x\n".repeat(9000) + ("q".repeat(2048) + "\n").repeat(1000));
        var p = PlanningInput.read(input, config(1024, 4), true); long end = 0;
        for (var r : p.strata()) { assertEquals(end, r.start()); end += r.rows(); }
        assertEquals(10000, end); assertEquals(1024, p.sample().rowCount());
        var last = p.sampling().windows().get(p.sampling().windows().size() - 1); assertEquals(10000, last.sourceRowStart() + last.rows());
        assertTrue(p.strata().stream().map(OrcSampling.Region::rows).distinct().count() > 1);
    }
    @Test void legacyParquetPlansRemainReadableWithoutTheOptionalForecast() throws Exception {
        Path input = sourceWithMetadata(), saved = temp.resolve("old.json"); var p = new ParquetPlanner(config(1024, 4)).run(input, null);
        var json = PlanIO.json().valueToTree(p); ((com.fasterxml.jackson.databind.node.ObjectNode) json).remove("outputForecast"); Files.writeString(saved, json.toString());
        ((com.fasterxml.jackson.databind.node.ObjectNode) json).put("modelVersion", "row-group-probes-v2"); Files.writeString(saved, json.toString());
        assertNull(PlanIO.read(saved).outputForecast());
    }
    @Test void legacyOrcPlansRemainReadableWithoutProbeDiagnostics() throws Exception {
        Path input = temp.resolve("source.parquet"); writeIntegers(input, new MessageType("original", Types.optional(PrimitiveType.PrimitiveTypeName.INT32).named("id")), false);
        var p = new OrcPlanner(config(1024, 4)).run(input); var json = (com.fasterxml.jackson.databind.node.ObjectNode) PlanIO.json().valueToTree(p);
        json.put("modelVersion", "orc-window-probes-v1"); json.remove("evidence"); for (var trial : json.path("trials")) ((com.fasterxml.jackson.databind.node.ObjectNode) trial).remove("probes");
        Path saved = temp.resolve("old-orc.json"); Files.writeString(saved, json.toString()); assertNull(OrcPlanIO.read(saved).evidence());
    }
    @Test void malformedStripeEvidenceIsRejected() throws Exception {
        Path input = temp.resolve("source.parquet"); writeIntegers(input, new MessageType("original", Types.optional(PrimitiveType.PrimitiveTypeName.INT32).named("id")), false);
        var p = new OrcPlanner(config(1024, 4)).run(input); var json = PlanIO.json().valueToTree(p);
        ((com.fasterxml.jackson.databind.node.ObjectNode) json.path("trials").get(0).path("probes").get(0)).put("dataBytes", 0);
        Path saved = temp.resolve("bad.json"); Files.writeString(saved, json.toString()); assertThrows(java.io.IOException.class, () -> OrcPlanIO.read(saved));
    }

    @Test void legacyStripeV2PlansStillValidateTheirProbeEvidence() throws Exception {
        Path input = temp.resolve("v2.parquet"); writeIntegers(input, new MessageType("original", Types.optional(PrimitiveType.PrimitiveTypeName.INT32).named("id")), false);
        var plan = new OrcPlanner(config(1024, 4)).run(input);
        var json = (com.fasterxml.jackson.databind.node.ObjectNode) PlanIO.json().valueToTree(plan);
        json.put("modelVersion", "orc-stripe-probes-v2"); ((com.fasterxml.jackson.databind.node.ObjectNode) json.path("evidence")).remove("checks");
        Path saved = temp.resolve("v2.json"); Files.writeString(saved, json.toString());
        assertEquals("orc-stripe-probes-v2", OrcPlanIO.read(saved).modelVersion());
        ((com.fasterxml.jackson.databind.node.ObjectNode) json.path("trials").get(0).path("probes").get(0)).put("dataBytes", 0);
        Files.writeString(saved, json.toString());
        assertThrows(java.io.IOException.class, () -> OrcPlanIO.read(saved));
    }
    @Test void longerCalibrationReplacesTheArtificialOneStripeAssumption() throws Exception {
        var probes = new ArrayList<OrcPlan.Probe>(); var regions = new ArrayList<OrcPlan.Region>();
        for (int i = 0; i < 4; i++) { regions.add(new OrcPlan.Region(i * 1000, 1000)); probes.add(probe(i, 100, 100, 10, false)); probes.add(probe(i, 200, 100, 10, false)); }
        probes.add(probe(-1, 1000, 100, 100, true));
        var estimate = OrcStripeModel.estimate(probes, regions, 4000);
        assertEquals(4, estimate.stripes()); assertEquals(400, estimate.dataBytes()); assertEquals(400, estimate.indexBytes());
    }
    @Test void conversionRefusesADifferentCsvSchemaThanTheForecast() throws Exception {
        Path input = temp.resolve("tokens.csv"), schema = temp.resolve("schema.json"); Files.writeString(input, "token\n001\n01\n");
        Files.writeString(schema, "{\"fields\":[{\"name\":\"token\",\"type\":\"STRING\",\"nullable\":false}]}");
        var plan = new ParquetPlanner(config(1024, 4)).run(input, null, schema); Path saved = temp.resolve("plan.json"); PlanIO.write(plan, saved);
        Files.writeString(schema, Files.readString(schema).replace("false", "true"));
        assertThrows(java.io.IOException.class, () -> ParquetConversion.convert(saved, null, temp.resolve("never.parquet"), new ConversionOptions(64L << 20, 128L << 20, 16384, schema)));
        assertFalse(Files.exists(temp.resolve("never.parquet")));
    }
    @Test void stableNaturalStripesStopPrefixGrowthBeforeTheLargestWindow() throws Exception {
        Path input = temp.resolve("binary.parquet"); var schema = new MessageType("data", Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).named("value"));
        var factory = new SimpleGroupFactory(schema); var value = org.apache.parquet.io.api.Binary.fromConstantByteArray(new byte[256]);
        try (var writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(input.toString())).withType(schema).withCompressionCodec(CompressionCodecName.SNAPPY).build()) {
            for (int r = 0; r < 100000; r++) writer.write(factory.newGroup().append("value", value));
        }
        var plan = new OrcPlanner(config(65536, 2)).run(input);
        assertTrue(plan.selected().probes().stream().flatMap(p -> p.stripes().stream()).anyMatch(OrcPlan.Stripe::natural));
        assertTrue(plan.selected().probeRows() < plan.sampling().sampledRows());
        assertEquals(0, plan.evidence().calibrationRows());
    }

    @Test void heterogeneousRegionsDoNotBorrowAnUnrelatedCalibrationRate() throws Exception {
        var e = OrcStripeModel.estimate(List.of(probe(0, 100, 100, 10, false), probe(1, 100, 10000, 10, false), probe(-1, 1000, 100, 10, true)),
                List.of(new OrcPlan.Region(0, 9900), new OrcPlan.Region(9900, 100)), 10000);
        assertEquals(19900, e.dataBytes());
    }
    @Test void weightedParquetGroupsUseSourceMassRatherThanProbeFrequency() throws Exception {
        int[] values = new int[128]; var random = new Random(7); for (int i = 64; i < values.length; i++) values[i] = random.nextInt();
        var table = Table.of(List.of(Column.ints("id", ColumnType.int32(), values, new BitSet())));
        var layout = new ParquetLayout(64, 4096, 4096);
        var measured = ParquetProbe.write(temp.resolve("probe.parquet"), table, List.of(new ParquetCandidate(Encoding.DELTA_BINARY_PACKED, CompressionCodecName.UNCOMPRESSED, -1)), layout.writerLayout(), 1 << 20);
        var model = new RowGroupModel.Column(measured.chunks(), null, List.of(99.0, 1.0));
        long expected = 99 * measured.chunks().get(0).dataBytes() + measured.chunks().get(1).dataBytes();
        assertEquals(expected, RowGroupModel.estimate(measured.footer(), List.of(model), 6400, layout).dataBytes());
    }
    @Test void productionSamplingAlignsGroupsAndRetainsTheTrueTail() throws Exception {
        Path input = temp.resolve("aligned.csv"); Files.writeString(input, "s\n" + "value\n".repeat(10000));
        var sample = OrcSampling.read(input, 10000, new SampleSpec(4096, 4), 1 << 20, CsvOptions.csv(), 1024);
        assertTrue(sample.table().rowCount() <= 4096);
        for (var window : sample.table().sampleWindows()) { assertEquals(0, window.sourceRowStart() % 1024); assertTrue(window.rows() >= 1024); }
        var last = sample.table().sampleWindows().get(sample.table().sampleWindows().size() - 1);
        assertEquals(10000, last.sourceRowStart() + last.rows()); assertEquals(10000 % 1024, last.rows() % 1024);
    }

}
