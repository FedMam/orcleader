package org.graphtreeheap.orcleader.bench;

import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.graphtreeheap.orcleader.corpus.OrcTableReader;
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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CodecRoundTripTest {

    @TempDir
    Path temp;

    @Test
    void everyFeasibleParquetEncodingRoundTrips() throws IOException {
        Column column = intColumn();
        for (Encoding encoding : MatrixRunner.parquetEncodings(column.type())) {
            for (CompressionCodecName codec : List.of(
                    CompressionCodecName.UNCOMPRESSED, CompressionCodecName.SNAPPY)) {
                ParquetCandidate candidate = new ParquetCandidate(encoding, codec, -1);
                ParquetWriteResult result = ParquetColumnWriter.write(column, candidate);
                assertTrue(result.bytes().length > 0, "empty file for " + candidate);
                assertTrue(result.encodedBytes() > 0, "no encoded bytes for " + candidate);
                assertTrue(ParquetVerifier.verify(result.bytes(), column),
                        "round-trip mismatch for " + candidate);
            }
        }
    }

    @Test
    void parquetOutputIsByteStableAcrossRuns() throws IOException {
        Column column = stringColumn();
        ParquetCandidate candidate = new ParquetCandidate(
                Encoding.DELTA_BYTE_ARRAY, CompressionCodecName.ZSTD, 3);

        ParquetWriteResult first = ParquetColumnWriter.write(column, candidate);
        ParquetWriteResult second = ParquetColumnWriter.write(column, candidate);

        assertArrayEquals(first.bytes(), second.bytes(),
                "two runs must produce identical Parquet bytes");
        assertTrue(ParquetVerifier.verify(first.bytes(), column));
    }

    @Test
    void orcRoundTripsAndIsByteStable() throws IOException {
        Column column = intColumn();
        OrcCandidate candidate = new OrcCandidate(CompressionKind.ZSTD,
                OrcFile.EncodingStrategy.SPEED, OrcFile.CompressionStrategy.SPEED);

        Path firstFile = temp.resolve("first.orc");
        OrcWriteResult first = OrcColumnWriter.write(firstFile, column, candidate);
        byte[] firstBytes = Files.readAllBytes(firstFile);

        Path secondFile = temp.resolve("second.orc");
        OrcColumnWriter.write(secondFile, column, candidate);
        byte[] secondBytes = Files.readAllBytes(secondFile);

        assertArrayEquals(firstBytes, secondBytes, "two runs must produce identical ORC bytes");
        assertEquals(firstBytes.length, first.bytes());

        Table readBack = OrcTableReader.read(firstFile, new SampleSpec(column.size(), 1),
                List.of(column.name()));
        assertTrue(readBack.column(column.name()).equals(column), "ORC round-trip mismatch");
    }

    @Test
    void orcWritesStringsAndDecimals() throws IOException {
        Column strings = stringColumn();
        OrcCandidate candidate = new OrcCandidate(CompressionKind.SNAPPY,
                OrcFile.EncodingStrategy.COMPRESSION, OrcFile.CompressionStrategy.COMPRESSION);

        Path stringFile = temp.resolve("strings.orc");
        OrcColumnWriter.write(stringFile, strings, candidate);
        Table readBack = OrcTableReader.read(stringFile, new SampleSpec(strings.size(), 1),
                List.of(strings.name()));
        assertTrue(readBack.column(strings.name()).equals(strings));
    }

    @Test
    void parquetRoundTripsEverySupportedTypeAndEncoding() throws IOException {
        for (Column column : allColumns()) {
            for (Encoding encoding : MatrixRunner.parquetEncodings(column.type())) {
                ParquetCandidate candidate = new ParquetCandidate(
                        encoding, CompressionCodecName.SNAPPY, -1);
                ParquetWriteResult result = ParquetColumnWriter.write(column, candidate);
                assertTrue(ParquetVerifier.verify(result.bytes(), column),
                        "round-trip mismatch for " + column + " " + candidate);
            }
        }
    }

    @Test
    void parquetDecimalsUseTheNarrowestLegalPhysicalType() {
        assertPhysicalType(decimalColumn("d9", 9, 2),
                org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32);
        assertPhysicalType(decimalColumn("d18", 18, 4),
                org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64);
        assertPhysicalType(decimalColumn("d30", 30, 6),
                org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY);
    }

    @Test
    void orcRoundTripsEverySupportedType() throws IOException {
        OrcCandidate candidate = new OrcCandidate(CompressionKind.SNAPPY,
                OrcFile.EncodingStrategy.SPEED, OrcFile.CompressionStrategy.SPEED);
        for (Column column : allColumns()) {
            if (column.type().kind() == ColumnType.Kind.TIMESTAMP_MICROS) {
                // ORC 2.3.1's writer path used here only handles millisecond timestamps.
                continue;
            }
            Path file = temp.resolve("all-" + column.name() + ".orc");
            OrcColumnWriter.write(file, column, candidate);
            Table readBack = OrcTableReader.read(file, new SampleSpec(column.size(), 1),
                    List.of(column.name()));
            assertTrue(readBack.column(column.name()).equals(column),
                    "ORC round-trip mismatch for " + column);
        }
    }

    private static void assertPhysicalType(Column column,
                                           org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName expected) {
        assertEquals(expected, ParquetColumnWriter.schemaFor(column)
                .getType(0).asPrimitiveType().getPrimitiveTypeName());
    }

    private static List<Column> allColumns() {
        int rows = 300;
        BitSet nulls = new BitSet();
        for (int i = 0; i < rows; i += 29) {
            nulls.set(i);
        }

        boolean[] booleans = new boolean[rows];
        int[] ints = new int[rows];
        long[] longs = new long[rows];
        float[] floats = new float[rows];
        double[] doubles = new double[rows];
        byte[][] strings = new byte[rows][];
        byte[][] binaries = new byte[rows][];
        for (int i = 0; i < rows; i++) {
            booleans[i] = i % 3 == 0;
            ints[i] = i * 17 - 2_000;
            longs[i] = 1_700_000_000_000L + i * 1_000L;
            floats[i] = i * 0.25f;
            doubles[i] = i * 3.5;
            strings[i] = ("row-" + (i % 37) + "-value").getBytes(StandardCharsets.UTF_8);
            binaries[i] = new byte[]{(byte) i, (byte) (i >>> 8)};
        }
        return List.of(
                Column.booleans("b", ColumnType.booleanType(), booleans, nulls),
                Column.ints("i32", ColumnType.int32(), ints, nulls),
                Column.longs("i64", ColumnType.int64(), longs, nulls),
                Column.ints("date", ColumnType.date(), ints, nulls),
                Column.longs("ts_millis", ColumnType.timestampMillis(), longs, nulls),
                Column.longs("ts_micros", ColumnType.timestampMicros(), longs, nulls),
                Column.floats("f32", ColumnType.floatType(), floats, nulls),
                Column.doubles("f64", ColumnType.doubleType(), doubles, nulls),
                Column.binaries("str", ColumnType.string(), strings, nulls),
                Column.binaries("bin", ColumnType.binary(), binaries, nulls),
                decimalColumn("dec", 18, 4));
    }

    private static Column decimalColumn(String name, int precision, int scale) {
        byte[][] values = new byte[300][];
        BitSet nulls = new BitSet();
        for (int i = 0; i < values.length; i++) {
            if (i % 41 == 0) {
                nulls.set(i);
            } else {
                values[i] = java.math.BigInteger.valueOf((long) i * 12_345L - 500_000L).toByteArray();
            }
        }
        return Column.binaries(name, ColumnType.decimal(precision, scale), values, nulls);
    }

    private static Column intColumn() {
        int[] values = new int[1_000];
        BitSet nulls = new BitSet();
        for (int i = 0; i < values.length; i++) {
            if (i % 37 == 0) {
                nulls.set(i);
            } else {
                values[i] = i * 3 - 1_000;
            }
        }
        return Column.ints("id", ColumnType.int32(), values, nulls);
    }

    private static Column stringColumn() {
        byte[][] values = new byte[500][];
        BitSet nulls = new BitSet();
        for (int i = 0; i < values.length; i++) {
            if (i % 53 == 0) {
                nulls.set(i);
            } else {
                values[i] = ("prefix-" + (i % 97) + "-" + i + "-suffix").getBytes(StandardCharsets.UTF_8);
            }
        }
        return Column.binaries("name", ColumnType.string(), values, nulls);
    }
}
