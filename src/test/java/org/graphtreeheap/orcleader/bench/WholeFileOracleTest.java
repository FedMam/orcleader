package org.graphtreeheap.orcleader.bench;

import org.apache.orc.*;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.graphtreeheap.orcleader.corpus.*;
import org.graphtreeheap.orcleader.table.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class WholeFileOracleTest {
    @TempDir Path temp;
    private static final WriteLayout LAYOUT = new WriteLayout(2, 128, 64, 65536, 4096, 1000);
    private static final OrcCandidate ORC = OrcColumnWriter.defaultCandidate();
    private Table table() {
        return Table.of(List.of(Column.ints("id", ColumnType.int32(), new int[]{3, 1, 2, 5, 4}, new BitSet()),
                Column.binaries("name", ColumnType.string(), new byte[][]{"a".getBytes(), "b".getBytes(),
                        "a".getBytes(), null, "c".getBytes()}, BitSet.valueOf(new long[]{8}))));
    }
    private OracleRunner runner(int cap) {
        return new OracleRunner(new OracleRunner.Config(
                List.of(new CodecSpec(CompressionCodecName.UNCOMPRESSED, -1)), List.of(ORC),
                List.of(LAYOUT), new TimingProtocol(1, 2), 4096, 1048576, cap, 60000));
    }
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> formats(Map<String, Object> report) {
        return (List<Map<String, Object>>) report.get("formats");
    }
    @Test void measuresRealWholeFilesAndReproducesEveryCandidateSize() throws Exception {
        var first = formats(runner(100).runTable(table(), temp));
        var second = formats(runner(100).runTable(table(), temp));
        assertEquals(12L, first.get(0).get("declaredCandidates"));
        for (int format = 0; format < first.size(); format++) {
            var a = first.get(format); var b = second.get(format);
            assertEquals(true, a.get("complete"), a.toString());
            assertEquals(a.get("oracleBytes"), b.get("oracleBytes"));
            var rowsA = (List<Map<String, Object>>) a.get("measurements");
            var rowsB = (List<Map<String, Object>>) b.get("measurements");
            long min = Long.MAX_VALUE;
            for (int i = 0; i < rowsA.size(); i++) {
                assertEquals(true, rowsA.get(i).get("verified"));
                assertEquals(rowsA.get(i).get("fileBytes"), rowsB.get(i).get("fileBytes"));
                assertEquals(2, ((List<?>) rowsA.get(i).get("writeTrials")).size());
                min = Math.min(min, (Long) rowsA.get(i).get("fileBytes"));
            }
            assertEquals(min, a.get("oracleBytes"));
        }
    }
    @Test void neverCallsCappedSearchACompleteOracle() throws Exception {
        var parquet = formats(runner(1).runTable(table(), temp)).get(0);
        assertEquals(false, parquet.get("complete"));
        assertNull(parquet.get("oracleBytes"));
        assertNotNull(parquet.get("bestMeasuredBytes"));
        assertEquals("search-budget", parquet.get("stopReason"));
    }
    @Test void writesDifferentParquetCodecsAndEncodingsAcrossMultipleGroups() throws Exception {
        Path file = temp.resolve("mixed.parquet");
        TableFileWriter.parquet(file, table(), List.of(
                new ParquetCandidate(Encoding.DELTA_BINARY_PACKED, CompressionCodecName.SNAPPY, -1),
                new ParquetCandidate(Encoding.RLE_DICTIONARY, CompressionCodecName.GZIP, 6)), LAYOUT);
        assertEquals(table().columns(), OracleInput.read(file, null, 20, 100000).columns());
        var meta = org.graphtreeheap.orcleader.metadata.MetadataReader.read(file, table(), List.of());
        assertEquals(3, meta.rowGroups());
        assertEquals("SNAPPY", meta.column("id").codec());
        assertEquals("GZIP", meta.column("name").codec());
        assertTrue(meta.column("id").encodings().contains("DELTA_BINARY_PACKED"));
    }
    @Test void preservesMixedTimestampUnitsAndSpecialFloatsInOrc() throws Exception {
        Table table = Table.of(List.of(
                Column.longs("ms", ColumnType.timestampMillis(), new long[]{-1, 0, 1}, new BitSet()),
                Column.longs("us", ColumnType.timestampMicros(), new long[]{-1, 0, 1}, new BitSet()),
                Column.doubles("special", ColumnType.doubleType(), new double[]{-0.0, Double.NaN, Double.POSITIVE_INFINITY}, new BitSet())));
        Path file = temp.resolve("units.orc");
        TableFileWriter.orc(file, table, ORC, LAYOUT);
        assertEquals(table.columns(), OracleInput.read(file, null, 10, 100000).columns());
        var metadata = org.graphtreeheap.orcleader.metadata.MetadataReader.read(file, table, List.of());
        assertEquals("1969-12-31T23:59:59.999999Z", metadata.column("us").statisticsMin());
        assertEquals("1969-12-31T23:59:59.999Z", metadata.column("ms").statisticsMin());
    }
    @Test void rejectsOversizedInputInsteadOfMeasuringAPrefix() throws Exception {
        Path file = temp.resolve("large.parquet");
        TableFileWriter.parquet(file, table(), List.of(
                new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1),
                new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1)), LAYOUT);
        assertThrows(java.io.IOException.class, () -> OracleInput.read(file, null, 4, 100000));
        assertThrows(java.io.IOException.class, () -> ParquetTableReader.read(file, new SampleSpec(1, 1), List.of(), 1));
        assertThrows(java.io.IOException.class, () -> OracleInput.read(file, null, 10, 10));
    }
    @Test void recordsUnavailableCodecWithoutClaimingAnOracle() throws Exception {
        var defaults = OracleRunner.Config.defaults();
        var runner = new OracleRunner(new OracleRunner.Config(
                List.of(new CodecSpec(CompressionCodecName.LZO, -1)), defaults.orcCandidates(),
                List.of(LAYOUT), new TimingProtocol(0, 1), 4096, 1048576, 100, 60000));
        var result = formats(runner.runTable(table(), temp)).get(0);
        assertEquals(false, result.get("complete"));
        assertNull(result.get("oracleBytes"));
        assertEquals("candidate-failures", result.get("stopReason"));
        assertTrue(result.get("measurements").toString().contains("LzoCodec"));
    }
    @Test void tinyDictionaryFallsBackAndPreservesValues() throws Exception {
        byte[][] values = new byte[100][];
        for (int i = 0; i < values.length; i++) values[i] = ("unique-" + i + "-" + "x".repeat(128)).getBytes();
        Table table = Table.of(List.of(Column.binaries("text", ColumnType.string(), values, new BitSet())));
        Path file = temp.resolve("fallback.parquet");
        TableFileWriter.parquet(file, table, List.of(new ParquetCandidate(Encoding.RLE_DICTIONARY,
                CompressionCodecName.SNAPPY, -1)), new WriteLayout(100, 128, 64, 65536, 4096, 1000));
        assertEquals(table.columns(), OracleInput.read(file, null, 200, 100000).columns());
        var metadata = org.graphtreeheap.orcleader.metadata.MetadataReader.read(file, table, List.of());
        assertTrue(metadata.column("text").encodings().contains("PLAIN"));
        assertFalse(metadata.column("text").encodings().contains("RLE_DICTIONARY"));
    }
    @Test void lowPrecisionDecimalWritesToOrcWithoutDefaultScaleInterference() throws Exception {
        Table table = Table.of(List.of(Column.binaries("decimal", ColumnType.decimal(9, 2),
                new byte[][]{java.math.BigInteger.valueOf(-123).toByteArray(),
                        java.math.BigInteger.valueOf(999999999).toByteArray()}, new BitSet())));
        Path file = temp.resolve("decimal.orc");
        TableFileWriter.orc(file, table, ORC, LAYOUT);
        assertEquals(table.columns(), OracleInput.read(file, null, 10, 100000).columns());
    }
    @Test void rejectsEmptyNestedStructBeforeDecodingAnyRows() throws Exception {
        Path file = temp.resolve("empty-struct.orc");
        var schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong())
                .addField("nested", TypeDescription.createStruct());
        try (Writer writer = OrcFile.createWriter(new org.apache.hadoop.fs.Path(file.toString()),
                OrcFile.writerOptions(new org.apache.hadoop.conf.Configuration()).setSchema(schema))) {
            var batch = schema.createRowBatch();
            batch.size = 2;
            ((org.apache.hadoop.hive.ql.exec.vector.LongColumnVector) batch.cols[0]).vector[0] = 1;
            ((org.apache.hadoop.hive.ql.exec.vector.LongColumnVector) batch.cols[0]).vector[1] = 2;
            batch.cols[1].noNulls = false;
            batch.cols[1].isNull[1] = true;
            writer.addRowBatch(batch);
        }
        var error = assertThrows(java.io.IOException.class,
                () -> OracleInput.read(file, null, 10, 100000));
        assertTrue(error.getMessage().contains("nested"), error.toString());
        // Schema errors must take precedence over a payload budget that would reject the first row.
        var early = assertThrows(java.io.IOException.class,
                () -> OracleInput.read(file, null, 10, 1));
        assertTrue(early.getMessage().contains("nested"), early.toString());
    }
    @Test void protocolVerifiesWarmupsAndRejectsUnstableSizes() throws Exception {
        int[] writes = {0}, reads = {0};
        assertThrows(IllegalStateException.class, () -> new TimingProtocol(1, 2).measure(
                () -> ++writes[0], value -> { reads[0]++; return true; }, Integer::longValue));
        assertEquals(2, reads[0]);
        assertThrows(IllegalStateException.class, () -> new TimingProtocol(0, 1).measure(
                () -> 1, value -> false, Integer::longValue));
    }
}
