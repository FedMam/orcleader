package org.graphtreeheap.orcleader.plan;

import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.corpus.SampleSpec;
import org.graphtreeheap.orcleader.table.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class ParquetPlannerTest {
    @TempDir Path temp;
    private static final ParquetCandidate PLAIN = new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1);
    private PlannerConfig config(ParquetLayout layout, int budget) {
        var defaults = PlannerConfig.defaults(temp.resolve("scratch"));
        return new PlannerConfig(new SampleSpec(512, 4), 10485760, List.of(layout), defaults.codecs(), 4, budget, 60000, false, null, defaults.tempDir());
    }
    private Path source(int rows, boolean strings) throws Exception {
        int[] ids = new int[rows]; byte[][] values = new byte[rows][];
        for (int i = 0; i < rows; i++) { ids[i] = i; values[i] = ("unique-" + i + "-" + "x".repeat(100)).getBytes(); }
        var columns = new ArrayList<Column>();
        columns.add(Column.ints("id", ColumnType.int32(), ids, new BitSet()));
        if (strings) columns.add(Column.binaries("value", ColumnType.string(), values, new BitSet()));
        Path file = temp.resolve("source-" + rows + ".parquet");
        TableFileWriter.parquet(file, Table.of(columns), Collections.nCopies(columns.size(), PLAIN), new WriteLayout(64, 128, 64, 65536, 4096, 1000));
        return file;
    }
    @Test void savesAndLoadsAllSettingsAndComparesWithTheWholeFileOracle() throws Exception {
        Path file = source(64, true);
        var layout = new ParquetLayout(16, 128, 64);
        var oracleConfig = new OracleRunner.Config(config(layout, 100).codecs(), List.of(OrcColumnWriter.defaultCandidate()),
                List.of(layout.writerLayout()), new TimingProtocol(0, 1), 512, 10485760, 1000, 60000);
        Path oracle = temp.resolve("oracle.json");
        Files.writeString(oracle, org.graphtreeheap.orcleader.report.Json.pretty(
                new OracleRunner(oracleConfig).run(file, null, temp.resolve("oracle-scratch"))));
        var plan = new ParquetPlanner(config(layout, 100)).run(file, oracle);
        Path saved = temp.resolve("plan.json"); PlanIO.write(plan, saved);
        assertEquals(plan, PlanIO.read(saved));
        assertEquals(60000, plan.settings().maxMillis());
        assertEquals(4, plan.settings().maxGroupProbes());
        assertEquals(config(layout, 100).codecs(), plan.settings().codecs());
        assertTrue(plan.search().columnSearchComplete());
        assertFalse(plan.search().fullConfigurationSearchComplete());
        assertEquals("complete-oracle", plan.oracleComparison().status());
        assertEquals(plan.selected().validation().actualBytes(), plan.oracleComparison().selectedActualBytes());
        assertTrue(plan.oracleComparison().predictionRelativeError() < 0.05, plan.toString());
        assertTrue(plan.oracleComparison().regret() >= 0 && plan.oracleComparison().regret() < 0.10);
        assertEquals("full-input", plan.selected().validation().scope());
        assertTrue(plan.selected().validation().verified());
        var damaged = PlanIO.json().readTree(oracle.toFile());
        ((com.fasterxml.jackson.databind.node.ObjectNode) damaged.path("source")).put("sha256", "0".repeat(64));
        Path mismatch = temp.resolve("mismatch.json"); Files.writeString(mismatch, damaged.toString());
        assertThrows(java.io.IOException.class, () -> OracleComparison.compare(plan, mismatch));
        damaged = PlanIO.json().readTree(oracle.toFile());
        ((com.fasterxml.jackson.databind.node.ObjectNode) damaged.path("formats").get(0)).put("oracleBytes", 1);
        Files.writeString(mismatch, damaged.toString());
        assertThrows(java.io.IOException.class, () -> OracleComparison.compare(plan, mismatch));
        damaged = PlanIO.json().readTree(oracle.toFile());
        ((com.fasterxml.jackson.databind.node.ObjectNode) damaged.path("environment").path("codecLibraries")).put("snappy", "different");
        Files.writeString(mismatch, damaged.toString());
        assertThrows(java.io.IOException.class, () -> OracleComparison.compare(plan, mismatch));
        assertTrue(plan.selected().predicted().footerBytes() > 0);
        assertTrue(plan.selected().predicted().indexBytes() > 0);
        assertEquals(12, plan.selected().predicted().framingBytes());
        Files.delete(file);
        assertTrue(PlanExplanation.render(PlanIO.read(saved)).contains("oracle comparison: complete-oracle"));
    }
    @Test void zeroAlternativeBudgetReturnsAValidatedBaselineWithIncompleteSearch() throws Exception {
        var plan = new ParquetPlanner(config(new ParquetLayout(64, 128, 64), 0)).run(source(64, false), null);
        assertFalse(plan.search().columnSearchComplete());
        assertEquals(0, plan.search().attemptedAlternatives());
        assertEquals(PLAIN, plan.selected().columns().get(0).selected());
        assertTrue(plan.selected().validation().verified());
        assertTrue(plan.selected().columns().get(0).alternatives().stream().anyMatch(a -> "not-evaluated".equals(a.status())));
    }
    @Test void unavailableCodecIsRecordedAndNeverSelected() throws Exception {
        var base = config(new ParquetLayout(64, 128, 64), 100);
        var cfg = new PlannerConfig(base.sample(), base.maxSampleBytes(), base.layouts(), List.of(
                new CodecSpec(CompressionCodecName.UNCOMPRESSED, -1), new CodecSpec(CompressionCodecName.LZO, -1)),
                4, 100, 60000, false, null, base.tempDir());
        var plan = new ParquetPlanner(cfg).run(source(64, false), null);
        assertFalse(plan.search().columnSearchComplete());
        assertNotEquals(CompressionCodecName.LZO, plan.selected().columns().get(0).selected().codec());
        assertTrue(plan.selected().columns().get(0).alternatives().stream().anyMatch(a -> a.reason().contains("LzoCodec")));
    }
    @Test void handlesMultipleSourceGroupsPagesAndDictionaryFallback() throws Exception {
        var plan = new ParquetPlanner(config(new ParquetLayout(128, 128, 64), 100)).run(source(256, true), null);
        assertTrue(plan.sampling().completeInput());
        assertEquals(2, plan.selected().predicted().rowGroups());
        assertTrue(plan.selected().validation().relativeError() < 0.10, plan.toString());
        assertTrue(plan.selected().columns().get(1).alternatives().stream().anyMatch(a ->
                a.candidate().encoding() == Encoding.RLE_DICTIONARY && a.estimate().dictionaryFallback()));
    }
    @Test void rejectsShortDisjointWindowsAndSamplePayloadOverflow() throws Exception {
        Path source = source(1024, false);
        var base = config(new ParquetLayout(128, 128, 64), 100);
        var small = new PlannerConfig(new SampleSpec(16, 1), base.maxSampleBytes(), base.layouts(), base.codecs(),
                4, 100, 60000, false, null, base.tempDir());
        assertTrue(assertThrows(java.io.IOException.class, () -> new ParquetPlanner(small).run(source, null))
                .getMessage().contains("contiguous"));
        var noMemory = new PlannerConfig(base.sample(), 1, base.layouts(), base.codecs(), 4, 100, 60000, false, null, base.tempDir());
        assertTrue(assertThrows(java.io.IOException.class, () -> new ParquetPlanner(noMemory).run(source, null))
                .getMessage().contains("payload"));
    }
    @Test void serializationRejectsUnknownVersionsAndIllegalSelectedEncoding() throws Exception {
        var plan = new ParquetPlanner(config(new ParquetLayout(64, 128, 64), 0)).run(source(64, false), null);
        var root = PlanIO.json().valueToTree(plan);
        ((com.fasterxml.jackson.databind.node.ObjectNode) root).put("schemaVersion", 999);
        Path saved = temp.resolve("bad.json"); Files.writeString(saved, root.toString());
        assertThrows(java.io.IOException.class, () -> PlanIO.read(saved));
        ((com.fasterxml.jackson.databind.node.ObjectNode) root).put("schemaVersion", 4294967297L);
        Files.writeString(saved, root.toString());
        assertThrows(java.io.IOException.class, () -> PlanIO.read(saved));
        root = PlanIO.json().valueToTree(plan);
        ((com.fasterxml.jackson.databind.node.ObjectNode) root.path("layouts").get(0).path("columns").get(0).path("selected"))
                .put("encoding", "DELTA_BYTE_ARRAY");
        Files.writeString(saved, root.toString());
        assertThrows(java.io.IOException.class, () -> PlanIO.read(saved));
    }
    @Test void partialSourceKeepsGapsAndReportsValidationScope() throws Exception {
        Path source = source(1024, true);
        var cfg = config(new ParquetLayout(64, 128, 64), 100);
        var plan = new ParquetPlanner(cfg).run(source, null);
        assertFalse(plan.sampling().completeInput());
        assertEquals(4, plan.sampling().windows().size());
        assertEquals(16, plan.selected().predicted().rowGroups());
        assertEquals("first-contiguous-sample-window", plan.selected().validation().scope());
        assertTrue(plan.selected().validation().rows() < plan.source().rows());
        assertTrue(plan.selected().warnings().stream().anyMatch(w -> w.contains("extrapolation")));
        assertTrue(PlanExplanation.render(plan).contains("conditional full-file forecast"));
        try (var files = Files.list(cfg.tempDir())) { assertTrue(files.findAny().isEmpty()); }
    }
    @Test void detectsPlainFallbackWithinAChunkThatAlsoHasDictionaryDataPages() throws Exception {
        byte[][] values = new byte[4096][];
        for (int i = 0; i < values.length; i++) values[i] = (i < 1024 ? "repeated-" + i % 8
                : "unique-" + i + "-" + "x".repeat(100)).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        var table = Table.of(List.of(Column.binaries("value", ColumnType.string(), values, new BitSet())));
        var choice = new ParquetCandidate(Encoding.RLE_DICTIONARY, CompressionCodecName.SNAPPY, -1);
        var measured = ParquetProbe.write(temp.resolve("mixed-pages.parquet"), table, List.of(choice),
                new WriteLayout(4096, 512, 2048, 65536, 4096, 1000), 10485760);
        var chunk = measured.chunks().get(0);
        assertTrue(chunk.encodings().contains("RLE_DICTIONARY"));
        assertTrue(chunk.plainDataPages());
        assertTrue(new RowGroupModel.Column(List.of(chunk), null).estimate(4096,
                new ParquetLayout(4096, 512, 2048), true).dictionaryFallback());
    }
}
