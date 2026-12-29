package org.graphtreeheap.orcleader.convert;

import org.apache.orc.*;
import org.graphtreeheap.orcleader.bench.OrcStream;
import org.graphtreeheap.orcleader.corpus.OrcTableReader;
import org.graphtreeheap.orcleader.plan.*;
import org.graphtreeheap.orcleader.runtime.RunMetadata;
import org.graphtreeheap.orcleader.table.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class OrcNormalizationTest {
    @TempDir Path temp;

    @Test void largeDirectStripeIsRepackedAndBothTargetsBecomeApplicable() throws Exception {
        Path input = temp.resolve("source.orc"), output = temp.resolve("normalized.orc");
        byte[][] values = new byte[280000][]; Arrays.fill(values, new byte[512]);
        var table = Table.of(List.of(Column.binaries("payload", ColumnType.binary(), values, new BitSet())));
        var schema = TypeDescription.fromString("struct<payload:binary>");
        var choice = new OrcConfiguration(CompressionKind.ZSTD, OrcFile.EncodingStrategy.SPEED, OrcFile.CompressionStrategy.SPEED, .8, 8L << 20, 262144, 1000);
        try (var writer = new OrcStream(input, schema, choice, Map.of("user", new byte[]{1, 2, 3}))) { writer.accept(table); }
        assertThrows(IOException.class, () -> InputAdmission.check(input, 128L << 20));
        var original = RunMetadata.source(input);
        var report = OrcNormalization.normalize(input, output, 1 << 20, 4096);
        assertEquals("normalized", report.get("status")); assertEquals(280000L, report.get("rows"));
        InputAdmission.check(output, 1 << 20);
        assertEquals(original, RunMetadata.source(input));
        assertEquals(RunMetadata.source(output).get("sha256"), report.get("outputSha256"));
        var d = PlannerConfig.defaults(temp.resolve("tmp"));
        var config = new PlannerConfig(new org.graphtreeheap.orcleader.corpus.SampleSpec(4096, 4), d.maxSampleBytes(),
                List.of(new ParquetLayout(1024, 4096, 4096)), d.codecs(), 4, 0, 120000, false, null, d.tempDir());
        assertEquals("convertible-with-default-budgets", new ParquetPlanner(config).run(output, null).applicability().status());
        assertEquals("convertible-with-default-budgets", new OrcPlanner(config, List.of(OrcConfiguration.defaults().get(0))).run(output).applicability().status());
        assertThrows(IOException.class, () -> OrcNormalization.normalize(input, output, 1 << 20, 4096));
    }

    @Test void timestampsNullsAndMetadataSurviveNormalization() throws Exception {
        Path input = temp.resolve("dates.orc"), output = temp.resolve("out.orc");
        var schema = TypeDescription.fromString("struct<t:timestamp,s:string>");
        BitSet nulls = new BitSet(); nulls.set(1);
        var table = Table.of(List.of(Column.longs("t", ColumnType.timestampMicros(), new long[]{-1000001, -1, 1}, new BitSet()),
                Column.binaries("s", ColumnType.string(), new byte[][]{"a".getBytes(), null, "б".getBytes(java.nio.charset.StandardCharsets.UTF_8)}, nulls)));
        try (var writer = new OrcStream(input, schema, OrcConfiguration.defaults().get(0), Map.of("orcleader.timestamp.unit.t", "micros".getBytes()))) { writer.accept(table); }
        var report = OrcNormalization.normalize(input, output, 1 << 20, 16);
        assertEquals(3L, report.get("rows"));
        var decoded = OrcTableReader.read(output, new org.graphtreeheap.orcleader.corpus.SampleSpec(3, 1), List.of());
        assertEquals(table.columns(), decoded.columns());
    }

    @Test void constrainedStringTypesAreRefusedWithoutPublishingOrChangingTheSource() throws Exception {
        for (String kind : List.of("char(64)", "varchar(64)")) {
            Path input = temp.resolve(kind.startsWith("char") ? "char.orc" : "varchar.orc");
            Path output = temp.resolve("out-" + input.getFileName());
            var schema = TypeDescription.fromString("struct<s:" + kind + ">");
            var table = Table.of(List.of(Column.binaries("s", ColumnType.string(), new byte[][]{"value".getBytes()}, new BitSet())));
            try (var writer = new OrcStream(input, schema, OrcConfiguration.defaults().get(0), Map.of())) { writer.accept(table); }
            var before = RunMetadata.source(input);
            assertTrue(assertThrows(IOException.class, () -> OrcNormalization.normalize(input, output, 1 << 20, 16)).getMessage().contains("CHAR/VARCHAR"));
            assertFalse(Files.exists(output)); assertEquals(before, RunMetadata.source(input));
        }
    }

    @Test void productionStripesRemainDecodableEvenWhenThePayloadCompressesExtremelyWell() throws Exception {
        Path input = temp.resolve("repeated.parquet"), saved = temp.resolve("production.json"), output = temp.resolve("production.orc");
        byte[][] values = new byte[280000][]; Arrays.fill(values, new byte[512]);
        var table = Table.of(List.of(Column.binaries("payload", ColumnType.binary(), values, new BitSet())));
        org.graphtreeheap.orcleader.bench.TableFileWriter.parquet(input, table,
                List.of(new org.graphtreeheap.orcleader.bench.ParquetCandidate(org.apache.parquet.column.Encoding.PLAIN,
                        org.apache.parquet.hadoop.metadata.CompressionCodecName.SNAPPY, -1)),
                new org.graphtreeheap.orcleader.bench.WriteLayout(8192, 4096, 4096, 65536, 4096, 1000));
        var compressed = new OrcConfiguration(CompressionKind.ZSTD, OrcFile.EncodingStrategy.SPEED, OrcFile.CompressionStrategy.SPEED, 0, 8L << 20, 262144, 1000);
        var plan = new OrcPlanner(PlannerConfig.defaults(temp.resolve("tmp")), List.of(compressed.baseline(), compressed)).run(input);
        assertEquals(CompressionKind.ZSTD, plan.selected().configuration().codec());
        OrcPlanIO.write(plan, saved);
        var report = OrcConversion.convert(saved, null, output, ConversionOptions.defaults());
        assertEquals("verified", report.get("status"));
        InputAdmission.check(output, 64L << 20);
        assertEquals(552, plan.evidence().maxRowBytes());
        assertEquals(plan, OrcPlanIO.read(saved));
        var json = PlanIO.readJson(saved);
        ((com.fasterxml.jackson.databind.node.ObjectNode) json.path("evidence")).remove("maxRowBytes");
        Files.writeString(saved, json.toString());
        assertThrows(IOException.class, () -> OrcPlanIO.read(saved));
    }
}
