package org.graphtreeheap.orcleader.metadata;

import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.graphtreeheap.orcleader.bench.OrcColumnWriter;
import org.graphtreeheap.orcleader.bench.ParquetCandidate;
import org.graphtreeheap.orcleader.bench.ParquetColumnWriter;
import org.graphtreeheap.orcleader.bench.ParquetWriteResult;
import org.graphtreeheap.orcleader.corpus.CorpusIO;
import org.graphtreeheap.orcleader.corpus.CsvOptions;
import org.graphtreeheap.orcleader.corpus.SampleSpec;
import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.ColumnType;
import org.graphtreeheap.orcleader.table.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetadataReaderTest {

    @TempDir
    Path tempDir;

    @Test
    void nestedParquetMetadataIncludesAncestorNullabilityAndRepetition() throws IOException {
        var schema = org.apache.parquet.schema.MessageTypeParser.parseMessageType("""
                message nested {
                  optional group parent { required int32 value; }
                  repeated int32 items;
                }
                """);
        Path file = tempDir.resolve("nested.parquet");
        var group = new org.apache.parquet.example.data.simple.SimpleGroupFactory(schema).newGroup();
        group.addGroup("parent").append("value", 7);
        group.append("items", 1).append("items", 2);
        try (var writer = org.apache.parquet.hadoop.example.ExampleParquetWriter
                .builder(new org.apache.hadoop.fs.Path(file.toString()))
                .withType(schema).withConf(new org.apache.hadoop.conf.Configuration()).build()) {
            writer.write(group);
        }
        FileMetadata metadata = MetadataReader.read(file, null, List.of());
        ColumnMetadata value = metadata.column("parent.value");
        assertTrue(value.nullable());
        assertFalse(value.repeated());
        assertEquals(1, value.maxDefinitionLevel());
        ColumnMetadata items = metadata.column("items");
        assertTrue(items.repeated());
        assertEquals(1, items.maxDefinitionLevel());
        assertEquals(1, items.maxRepetitionLevel());
    }

    @Test
    void allNullOrcColumnsHaveNoExtrema() throws IOException {
        BitSet nulls = new BitSet();
        nulls.set(0, 3);
        for (Column column : List.of(
                Column.booleans("flag", ColumnType.booleanType(), new boolean[3], nulls),
                Column.longs("number", ColumnType.int64(), new long[3], nulls))) {
            Path file = tempDir.resolve(column.name() + ".orc");
            OrcColumnWriter.write(file, column, OrcColumnWriter.defaultCandidate());
            ColumnMetadata metadata = MetadataReader.read(file, null, List.of()).column(column.name());
            assertEquals(0, metadata.valueCount());
            assertNull(metadata.statisticsMin());
            assertNull(metadata.statisticsMax());
        }
    }

    @Test
    void readsParquetFooterAndColumnChunkStatistics() throws IOException {
        int[] values = new int[100];
        BitSet nulls = new BitSet();
        for (int i = 0; i < values.length; i++) {
            values[i] = i * 3;
        }
        nulls.set(7);
        Column column = Column.ints("id", ColumnType.int32(), values, nulls);
        ParquetWriteResult result = ParquetColumnWriter.write(column,
                new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1));
        Path file = tempDir.resolve("ids.parquet");
        Files.write(file, result.bytes());

        FileMetadata metadata = MetadataReader.read(file, null, List.of());

        assertEquals("PARQUET", metadata.format());
        assertEquals(100, metadata.rowCount());
        assertTrue(metadata.rowCountExact());
        assertEquals(1, metadata.rowGroups());
        assertEquals(1, metadata.columns().size());
        ColumnMetadata leaf = metadata.column("id");
        assertNotNull(leaf);
        assertEquals("id", leaf.path());
        assertEquals("INT32", leaf.physicalType());
        assertTrue(leaf.nullable());
        assertFalse(leaf.repeated());
        assertEquals(1, leaf.maxDefinitionLevel());
        assertEquals(0, leaf.maxRepetitionLevel());
        assertEquals(100, leaf.valueCount());
        assertTrue(leaf.compressedBytes() > 0);
        assertTrue(leaf.uncompressedBytes() > 0);
        assertEquals("0", leaf.statisticsMin());
        assertEquals("297", leaf.statisticsMax());
        assertEquals(1L, leaf.statisticsNullCount());
    }

    @Test
    void readsOrcFooterAndColumnStatistics() throws IOException {
        long[] values = new long[64];
        BitSet nulls = new BitSet();
        for (int i = 0; i < values.length; i++) {
            values[i] = 1_000L + i;
        }
        nulls.set(3);
        Column column = Column.longs("ts", ColumnType.int64(), values, nulls);
        Path file = tempDir.resolve("values.orc");
        OrcColumnWriter.write(file, column, OrcColumnWriter.defaultCandidate());

        FileMetadata metadata = MetadataReader.read(file, null, List.of());

        assertEquals("ORC", metadata.format());
        assertEquals(64, metadata.rowCount());
        assertTrue(metadata.rowGroups() >= 1);
        assertEquals(1, metadata.columns().size());
        ColumnMetadata leaf = metadata.column("ts");
        assertNotNull(leaf);
        assertEquals("LONG", leaf.physicalType());
        // ORC footer statistics count non-null values, so the single NULL is excluded.
        assertEquals(63, leaf.valueCount());
        assertEquals("1000", leaf.statisticsMin());
        assertEquals("1063", leaf.statisticsMax());
    }

    @Test
    void readsOrcDateStatisticsAsIsoDates() throws IOException {
        Column column = Column.ints("day", ColumnType.date(),
                new int[]{0, 10, 100}, new BitSet());
        Path file = tempDir.resolve("days.orc");
        OrcColumnWriter.write(file, column, OrcColumnWriter.defaultCandidate());

        ColumnMetadata leaf = MetadataReader.read(file, null, List.of()).column("day");

        assertNotNull(leaf);
        assertEquals("DATE", leaf.physicalType());
        assertEquals("1970-01-01", leaf.statisticsMin());
        assertEquals("1970-04-11", leaf.statisticsMax());
    }

    @Test
    void infersCsvMetadataFromTheSample() throws IOException {
        Path file = tempDir.resolve("people.csv");
        Files.writeString(file, """
                id,name,amount
                1,Alice,1.5
                2,Bob,
                3,Carol,3.25
                """, StandardCharsets.UTF_8);
        Table sample = CorpusIO.read(file, new SampleSpec(100, 1), List.of(), CsvOptions.csv());

        FileMetadata metadata = MetadataReader.read(file, sample, List.of());

        assertEquals("CSV", metadata.format());
        assertEquals(3, metadata.rowCount());
        assertEquals(3, metadata.columns().size());
        ColumnMetadata amount = metadata.column("amount");
        assertNotNull(amount);
        assertEquals("DOUBLE", amount.physicalType());
        assertTrue(amount.nullable());
        assertEquals(1L, amount.statisticsNullCount());
        assertFalse(metadata.column("id").nullable());
    }

    @Test
    void selectedColumnsFilterTheFooterView() throws IOException {
        Path file = tempDir.resolve("people.csv");
        Files.writeString(file, "id,name\n1,Alice\n2,Bob\n", StandardCharsets.UTF_8);
        Table sample = CorpusIO.read(file, new SampleSpec(100, 1), List.of("name"), CsvOptions.csv());

        FileMetadata metadata = MetadataReader.read(file, sample, List.of("name"));

        assertEquals(1, metadata.columns().size());
        assertEquals("name", metadata.columns().get(0).name());
    }
}
