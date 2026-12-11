package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.corpus.*;
import org.graphtreeheap.orcleader.table.*;
import org.graphtreeheap.orcleader.report.ProfileOutput;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class FullScanAndSamplingTest {
    @TempDir Path temp;
    @SuppressWarnings("unchecked")
    private Map<String, Object> column(Map<String, Object> scan, String name) {
        return (Map<String, Object>) ((Map<?, ?>) scan.get("columns")).get(name);
    }
    @Test void fullPassFindsRareValuesOutsideSampleAndSeparatesScopes() throws Exception {
        Path file = temp.resolve("rare.csv");
        Files.writeString(file, "id\n" + "0\n".repeat(3000) + "rare\n");
        var config = new AnalyzeConfig(new SampleSpec(10, 1), List.of(), CsvOptions.forPath(file), ProfilerConfig.defaults());
        var profile = new ProfileRunner(config).run(file, true, 10, 1000);
        assertEquals(1, profile.column("id").distinctCount());
        var full = column(profile.fullScan(), "id");
        assertEquals(2L, full.get("distinct"));
        assertEquals(true, full.get("distinctExact"));
        assertEquals(3001L, full.get("rows"));
        var json = ProfileOutput.toMap(profile);
        assertEquals("sample", ((Map<?, ?>) json.get("scopes")).get("columns"));
        assertNotNull(((Map<?, ?>) json.get("sample")).get("windows"));
    }
    @Test void boundsExactKeysByBytesAndEntriesThenContinuesHll() throws Exception {
        Path file = temp.resolve("distinct.csv");
        StringBuilder text = new StringBuilder("id\n");
        for (int i = 0; i < 5000; i++) text.append("long-key-").append(i).append('\n');
        Files.writeString(file, text);
        for (var budget : List.of(new long[]{2, 1000}, new long[]{10000, 10})) {
            var full = column(FullScanProfiler.scan(file, List.of(), CsvOptions.forPath(file), (int) budget[0], budget[1]), "id");
            assertEquals(false, full.get("distinctExact"));
            assertEquals(5000L, full.get("rows"));
            assertTrue(Math.abs((Long) full.get("distinct") - 5000) < 150);
            assertTrue((Long) full.get("dictionaryKeyBytesLowerBound") <= budget[1]);
            assertTrue(((List<?>) full.get("growth")).size() <= 15);
            assertFalse(full.get("budgetExhausted").toString().isBlank());
        }
    }
    @Test void parquetWindowsRecordSourceRowsAndDoNotCompareAcrossGaps() throws Exception {
        Path file = temp.resolve("groups.parquet");
        Table table = Table.of(List.of(Column.ints("id", ColumnType.int32(),
                new int[]{0, 1, 1000, 1001, -1000, -999, 3000, 3001}, new BitSet())));
        TableFileWriter.parquet(file, table, List.of(new ParquetCandidate(Encoding.PLAIN,
                CompressionCodecName.UNCOMPRESSED, -1)), new WriteLayout(2, 128, 64, 65536, 4096, 1000));
        Table sample = CorpusIO.read(file, new SampleSpec(4, 2), List.of());
        assertEquals(List.of(0L, 4L), sample.sampleWindows().stream().map(SampleWindow::sourceRowStart).toList());
        assertEquals(List.of(0, 2), sample.sampleWindows().stream().map(SampleWindow::sourceUnit).toList());
        var profile = new TableProfiler(ProfilerConfig.defaults()).profile(sample,
                org.graphtreeheap.orcleader.metadata.MetadataReader.read(file, sample, List.of()));
        assertEquals(2, profile.column("id").sortedness().comparisons());
        assertEquals(0, profile.column("id").sortedness().decreasing());
        assertEquals(4, profile.column("id").runLengths().runs());
        var full = column(FullScanProfiler.scan(file, List.of(), null, 100, 10000), "id");
        assertEquals(8L, full.get("rows"));
        assertEquals(8L, full.get("distinct"));
    }
    @Test void unsupportedFieldsRemainVisibleAndWholeFileOracleRefusesOmissions() throws Exception {
        var schema = org.apache.parquet.schema.MessageTypeParser.parseMessageType(
                "message mixed { optional int32 id; optional group nested { optional int32 value; } }");
        Path file = temp.resolve("mixed.parquet");
        var group = new org.apache.parquet.example.data.simple.SimpleGroupFactory(schema).newGroup();
        group.append("id", 1).addGroup("nested").append("value", 2);
        try (var writer = org.apache.parquet.hadoop.example.ExampleParquetWriter
                .builder(new org.apache.hadoop.fs.Path(file.toString())).withType(schema)
                .withConf(new org.apache.hadoop.conf.Configuration()).build()) { writer.write(group); }
        var profile = new ProfileRunner(AnalyzeConfig.defaults()).run(file);
        assertTrue(ProfileOutput.toMap(profile).get("metadataOnly").toString().contains("nested.value"));
        assertThrows(java.io.IOException.class, () -> CorpusIO.readComplete(file, null, 10, 100000));
    }
    @Test void emptyParquetRetainsSchemaAndZeroFullSourceCounts() throws Exception {
        Path file = temp.resolve("empty.parquet");
        TableFileWriter.parquet(file, Table.of(List.of(Column.ints("id", ColumnType.int32(), new int[0], new BitSet()))),
                List.of(new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1)), WriteLayout.defaults().get(0));
        var profile = new ProfileRunner(AnalyzeConfig.defaults()).run(file, true, 10, 1000);
        assertEquals(0, profile.sampledRows());
        assertEquals(0L, column(profile.fullScan(), "id").get("distinct"));
        assertEquals(List.of(), profile.sampleWindows());
    }
    @Test void orcScanCrossesStripesAndSampleCoordinatesRemainReproducible() throws Exception {
        int count = 12000;
        byte[][] values = new byte[count][];
        for (int i = 0; i < count; i++) values[i] = ("unique-" + i + "-" + "x".repeat(120)).getBytes();
        Table table = Table.of(List.of(Column.binaries("id", ColumnType.string(), values, new BitSet())));
        Path file = temp.resolve("stripes.orc");
        TableFileWriter.orc(file, table, OrcColumnWriter.defaultCandidate(),
                new WriteLayout(1024, 4096, 4096, 4096, 4096, 1000));
        assertTrue(org.graphtreeheap.orcleader.metadata.MetadataReader.read(file, table, List.of()).rowGroups() > 1);
        Table sample = CorpusIO.read(file, new SampleSpec(6, 3), List.of());
        assertEquals(List.of(0L, 4000L, 8000L), sample.sampleWindows().stream().map(SampleWindow::sourceRowStart).toList());
        var full = column(FullScanProfiler.scan(file, List.of(), null, 100, 10000), "id");
        assertEquals((long) count, full.get("rows"));
        assertTrue(Math.abs((Long) full.get("distinct") - count) < 400);
    }
}
