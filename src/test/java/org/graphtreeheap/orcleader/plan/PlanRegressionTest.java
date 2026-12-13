package org.graphtreeheap.orcleader.plan;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.corpus.*;
import org.graphtreeheap.orcleader.table.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.function.Consumer;
import static org.junit.jupiter.api.Assertions.*;

class PlanRegressionTest {
    @TempDir Path temp;
    private static final ParquetCandidate BASE = new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1);
    private Path integers(int rows, int groupRows) throws Exception {
        int[] values = new int[rows]; Arrays.setAll(values, i -> i);
        Path path = temp.resolve("ints-" + rows + ".parquet");
        TableFileWriter.parquet(path, Table.of(List.of(Column.ints("id", ColumnType.int32(), values, new BitSet()))),
                List.of(BASE), new WriteLayout(groupRows, 4096, 4096, 65536, 4096, 1000));
        return path;
    }
    private PlannerConfig baselineConfig() {
        var d = PlannerConfig.defaults(temp.resolve("scratch"));
        return new PlannerConfig(d.sample(), d.maxSampleBytes(), d.layouts(), d.codecs(), 4, 0, 120000, false, null, d.tempDir());
    }
    @Test void defaultWindowsCrossSmallPhysicalGroupsAndCoverSmallInputs() throws Exception {
        var plan = new ParquetPlanner(baselineConfig()).run(integers(8192, 512), null);
        assertTrue(plan.sampling().completeInput());
        assertEquals(8192, plan.sampling().sampledRows());
        assertTrue(plan.layouts().stream().allMatch(l -> l.status().equals("ok")));
        Path saved = temp.resolve("plan.json"); PlanIO.write(plan, saved);
        assertEquals(plan, PlanIO.read(saved));
    }
    @Test void alignedProbesUseTheCorrectRowsInsideAMisalignedSourceWindow() throws Exception {
        int[] values = new int[24]; Arrays.setAll(values, i -> i + 3);
        var window = new SampleWindow(0, 24, 3, -1, -1, "test-interval");
        var sample = Table.of(List.of(Column.ints("id", ColumnType.int32(), values, new BitSet())), 1000)
                .withSampleWindows(List.of(window));
        var input = new PlanningInput(sample, new ParquetPlan.Source("unused", "0".repeat(64), 1, 1000, "test", null),
                new ParquetPlan.Sampling(24, 1, 24, false, List.of(window)), List.of());
        var groups = input.probes(new ParquetLayout(8, 128, 128), 4).groups();
        assertEquals(2, groups.size());
        assertEquals(8, groups.get(0).columns().get(0).intValue(0));
        assertEquals(16, groups.get(1).columns().get(0).intValue(0));
        assertEquals(23, groups.get(1).columns().get(0).intValue(7));
    }
    @Test void metadataPositionsDoNotAliasOneOfFourObservedGroups() throws Exception {
        byte[][] values = new byte[128000][];
        byte[][] strings = {null, "a".repeat(512).getBytes(), "b".repeat(512).getBytes(), "c".repeat(512).getBytes()};
        BitSet nulls = new BitSet(values.length);
        for (int i = 0; i < values.length; i++) {
            int group = i / 1024 % 4; values[i] = strings[group]; if (group == 0) nulls.set(i);
        }
        var table = Table.of(List.of(Column.binaries("value", ColumnType.string(), values, nulls)));
        Path source = temp.resolve("periodic.parquet");
        TableFileWriter.parquet(source, table, List.of(new ParquetCandidate(Encoding.RLE_DICTIONARY, CompressionCodecName.SNAPPY, -1)),
                new WriteLayout(32768, 4096, 4096, 65536, 4096, 1000));
        var plan = new ParquetPlanner(PlannerConfig.defaults(temp.resolve("scratch"))).run(source, null);
        long best = Long.MAX_VALUE, selected = 0;
        for (var layout : plan.layouts()) {
            var actual = ParquetProbe.write(temp.resolve("actual.parquet"), table,
                    layout.columns().stream().map(ParquetPlan.ColumnPlan::selected).toList(), layout.layout().writerLayout(), 134217728);
            best = Math.min(best, actual.bytes());
            if (layout.id().equals(plan.selectedLayoutId())) selected = actual.bytes();
            assertTrue(Math.abs((double) layout.predicted().totalBytes() - actual.bytes()) / actual.bytes() < 0.03, layout.toString());
        }
        assertTrue(selected <= best * 1.03, "selected " + selected + ", best finalist " + best);
    }
    @Test void largeRequestedSampleFitsATinySourceWithSmallHeap() throws Exception {
        Path source = integers(6, 512), saved = temp.resolve("tiny-plan.json"), log = temp.resolve("small-heap.log");
        var process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx96m", "-cp",
                System.getProperty("java.class.path"), "org.graphtreeheap.orcleader.cli.Main", "plan", "--input", source.toString(),
                "--out", saved.toString(), "--sample-rows", "50000000", "--max-sample-bytes", "1024", "--max-candidates", "0",
                "--temp-dir", temp.resolve("scratch").toString()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        assertTrue(process.waitFor(60, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(0, process.exitValue(), Files.readString(log));
        assertEquals(6, PlanIO.read(saved).sampling().sampledRows());
    }
    @Test void payloadIsRejectedWhileCollectingBothNativeAndCsvSamples() throws Exception {
        Path nativeSource = integers(8192, 512), csv = temp.resolve("tokens.csv");
        Files.writeString(csv, "value\n" + ("x".repeat(200) + "\n").repeat(100));
        var d = baselineConfig();
        var config = new PlannerConfig(d.sample(), 1024, d.layouts(), d.codecs(), 4, 0, 120000, false, null, d.tempDir());
        for (var source : List.of(nativeSource, csv)) assertTrue(assertThrows(IOException.class,
                () -> new ParquetPlanner(config).run(source, null)).getMessage().contains("payload"));
    }
    @Test void rejectsInvalidFinalistsCountersWindowsAndFractionalSettings() throws Exception {
        var plan = new ParquetPlanner(baselineConfig()).run(integers(6, 512), null);
        List<Consumer<ObjectNode>> mutations = List.of(
                root -> { for (var l : root.path("layouts")) if (!l.path("id").asText().equals(plan.selectedLayoutId())) ((ObjectNode) l).putNull("validation"); },
                root -> ((ObjectNode) root.path("search")).put("evaluatedColumnCandidates", 0),
                root -> ((ObjectNode) root.path("search")).put("columnSearchComplete", true),
                root -> ((com.fasterxml.jackson.databind.node.ArrayNode) root.path("sampling").path("windows")).remove(0),
                root -> ((ObjectNode) root.path("layouts").get(0).path("validation")).put("relativeError", 0.5),
                root -> ((ObjectNode) root.path("layouts").get(0).path("layout")).put("rowGroupRows", 1024.5),
                root -> ((ObjectNode) root.path("settings").path("codecs").get(1)).put("level", -2),
                root -> root.put("modelVersion", "row-group-probes-v1"));
        for (var mutate : mutations) {
            ObjectNode root = PlanIO.json().valueToTree(plan); mutate.accept(root);
            Path bad = temp.resolve("bad.json"); Files.writeString(bad, root.toString());
            assertThrows(IOException.class, () -> PlanIO.read(bad));
        }
    }
    @Test void rejectsDuplicateMissingAndOutOfSpaceOracleMeasurements() throws Exception {
        Path source = integers(6, 512), oracle = temp.resolve("oracle.json");
        var config = baselineConfig();
        var oracleConfig = new OracleRunner.Config(config.codecs(), List.of(OrcColumnWriter.defaultCandidate()),
                config.layouts().stream().map(ParquetLayout::writerLayout).toList(), new TimingProtocol(0, 1), 100, 1048576, 1000, 120000);
        Files.writeString(oracle, org.graphtreeheap.orcleader.report.Json.pretty(new OracleRunner(oracleConfig).run(source, null, temp.resolve("oracle-scratch"))));
        var plan = new ParquetPlanner(config).run(source, oracle);
        List<Consumer<ObjectNode>> mutations = List.of(
                root -> { var measurements = (com.fasterxml.jackson.databind.node.ArrayNode) root.path("formats").get(0).path("measurements");
                    measurements.set(1, measurements.get(0).deepCopy()); },
                root -> ((com.fasterxml.jackson.databind.node.ArrayNode) root.path("formats").get(0).path("measurements")).remove(0),
                root -> ((com.fasterxml.jackson.databind.node.ArrayNode) root.path("formats").get(0).path("measurements").get(0).path("configuration")).set(0, PlanIO.json().getNodeFactory().textNode("unknown")));
        for (var mutate : mutations) {
            ObjectNode root = (ObjectNode) PlanIO.readJson(oracle); mutate.accept(root);
            Path bad = temp.resolve("bad-oracle.json"); Files.writeString(bad, root.toString());
            assertThrows(IOException.class, () -> OracleComparison.compare(plan, bad));
        }
    }
    @Test void partialCsvOracleMustUseTheSameEffectiveDialectIncludingInferredDefaults() throws Exception {
        Path source = temp.resolve("tokens.csv"); Files.writeString(source, "a,b\n" + "x,\n".repeat(20000));
        var d = baselineConfig(); var layout = new ParquetLayout(4096, 16384, 16384);
        var config = new PlannerConfig(d.sample(), d.maxSampleBytes(), List.of(layout), d.codecs(), 4, 0, 120000, false, CsvOptions.csv(), d.tempDir());
        var plan = new ParquetPlanner(config).run(source, null);
        var oracleConfig = new OracleRunner.Config(d.codecs(), List.of(OrcColumnWriter.defaultCandidate()), List.of(layout.writerLayout()),
                new TimingProtocol(0, 1), 25000, 67108864, 1, 120000);
        for (var options : Arrays.asList(null, new CsvOptions(',', true, false, false))) {
            var report = new OracleRunner(oracleConfig).run(source, options, temp.resolve("oracle-scratch"));
            Path oracle = temp.resolve("csv-oracle.json"); Files.writeString(oracle, org.graphtreeheap.orcleader.report.Json.pretty(report));
            if (options == null) {
                assertEquals("partial-oracle", OracleComparison.compare(plan, oracle).status());
                var root = (ObjectNode) PlanIO.readJson(oracle); root.remove("effectiveCsvOptions"); Files.writeString(oracle, root.toString());
                assertThrows(IOException.class, () -> OracleComparison.compare(plan, oracle));
            } else assertThrows(IOException.class, () -> OracleComparison.compare(plan, oracle));
        }
    }
}
