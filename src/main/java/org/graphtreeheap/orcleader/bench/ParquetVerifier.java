package org.graphtreeheap.orcleader.bench;

import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.schema.MessageType;
import org.graphtreeheap.orcleader.table.Column;

import java.io.IOException;
import java.util.Arrays;

/** Decodes a one-column Parquet file and checks it against the source column. */
public final class ParquetVerifier {

    private ParquetVerifier() {
    }

    public static boolean verify(byte[] bytes, Column expected) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(new InMemoryInputFile(bytes))) {
            MessageType schema = file.getFooter().getFileMetaData().getSchema();
            MessageColumnIO columnIO = new ColumnIOFactory().getColumnIO(schema);
            int row = 0;
            PageReadStore pages;
            while ((pages = file.readNextRowGroup()) != null) {
                RecordReader<Group> reader = columnIO.getRecordReader(pages, new GroupRecordConverter(schema));
                long pageRows = pages.getRowCount();
                for (long i = 0; i < pageRows; i++) {
                    Group group = reader.read();
                    if (group == null || row >= expected.size() || !matches(group, expected, row)) {
                        return false;
                    }
                    row++;
                }
            }
            return row == expected.size();
        }
    }

    private static boolean matches(Group group, Column expected, int row) {
        boolean present = group.getFieldRepetitionCount(0) > 0;
        if (expected.isNull(row)) {
            return !present;
        }
        if (!present) {
            return false;
        }
        return switch (expected.type().kind()) {
            case BOOLEAN -> group.getBoolean(0, 0) == expected.booleanValue(row);
            case INT32, DATE -> group.getInteger(0, 0) == expected.intValue(row);
            case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> group.getLong(0, 0) == expected.longValue(row);
            case FLOAT -> Float.floatToRawIntBits(group.getFloat(0, 0))
                    == Float.floatToRawIntBits(expected.floatValue(row));
            case DOUBLE -> Double.doubleToRawLongBits(group.getDouble(0, 0))
                    == Double.doubleToRawLongBits(expected.doubleValue(row));
            case STRING, BINARY -> Arrays.equals(
                    group.getBinary(0, 0).getBytes(), expected.bytesValue(row));
            case DECIMAL -> decimalEquals(group, expected, row);
        };
    }

    private static boolean decimalEquals(Group group, Column expected, int row) {
        int precision = expected.type().precision();
        java.math.BigInteger actual;
        if (precision <= 9) {
            actual = java.math.BigInteger.valueOf(group.getInteger(0, 0));
        } else if (precision <= 18) {
            actual = java.math.BigInteger.valueOf(group.getLong(0, 0));
        } else {
            actual = new java.math.BigInteger(group.getBinary(0, 0).getBytes());
        }
        return actual.equals(new java.math.BigInteger(expected.bytesValue(row)));
    }
}
