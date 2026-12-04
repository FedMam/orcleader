package org.graphtreeheap.orcleader.corpus;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DecimalColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.orc.RecordReader;
import org.apache.orc.TypeDescription;
import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.ColumnType;
import org.graphtreeheap.orcleader.table.Table;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.logging.Logger;

/**
 * Samples an ORC file by seeking to row offsets spread across the file and
 * reading contiguous batches from each offset.
 */
public final class OrcTableReader {

    private static final Logger LOG = Logger.getLogger(OrcTableReader.class.getName());

    /**
     * ORC timestamps are zone-less and carry no declared unit. Files written by
     * the benchmark harness record the original unit here so a millisecond
     * column round-trips as milliseconds; everything else defaults to micros.
     */
    public static final String TIMESTAMP_UNIT_KEY = "orcleader.timestamp.unit";

    private OrcTableReader() {
    }

    public static Table read(Path path, SampleSpec sample, List<String> selectedColumns) throws IOException {
        Objects.requireNonNull(path, "path");
        Configuration conf = new Configuration();
        org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(path.toAbsolutePath().toString());
        Reader reader = OrcFile.createReader(hadoopPath, OrcFile.readerOptions(conf));
        TypeDescription schema = reader.getSchema();
        List<TypeDescription> children = schema.getChildren();
        if (children == null || children.isEmpty()) {
            throw new IOException("ORC file has no columns: " + path);
        }

        Set<String> wanted = selectedColumns == null || selectedColumns.isEmpty()
                ? null : new LinkedHashSet<>(selectedColumns);
        boolean millisecondTimestamps = usesMillisecondTimestamps(reader);
        List<Field> fields = new ArrayList<>();
        List<String> fieldNames = schema.getFieldNames();
        for (int i = 0; i < children.size(); i++) {
            TypeDescription field = children.get(i);
            String name = fieldNames.get(i);
            if (wanted != null && !wanted.contains(name)) {
                continue;
            }
            ColumnType type = mapType(field);
            if (type != null && type.isTimestamp() && millisecondTimestamps) {
                type = ColumnType.timestampMillis();
            }
            if (type == null) {
                LOG.warning("skipping ORC column '" + name
                        + "' of unsupported type " + field.getCategory());
                continue;
            }
            fields.add(new Field(i, name, type));
        }
        if (fields.isEmpty()) {
            throw new IOException("no readable flat columns in " + path);
        }

        long totalRows = reader.getNumberOfRows();
        if (totalRows == 0) {
            throw new IOException("ORC file has no rows: " + path);
        }
        int windows = (int) Math.min(sample.windows(), Math.max(1, totalRows));
        List<ColumnBuffer> buffers = new ArrayList<>(fields.size());
        for (Field field : fields) {
            buffers.add(new ColumnBuffer(field, sample.maxRows()));
        }

        int sampled = 0;
        long nextRow = 0;
        try (RecordReader rows = reader.rows()) {
            for (int w = 0; w < windows; w++) {
                int quota = sample.rowsPerWindow(w, windows);
                if (quota == 0) {
                    continue;
                }
                // Spread the window over the file, but never start before the
                // previous window ended: when the sample covers the whole file
                // the spread positions alone would overlap.
                long start = Math.max(totalRows * w / windows, nextRow);
                if (start >= totalRows) {
                    break;
                }
                rows.seekToRow(start);
                VectorizedRowBatch batch = schema.createRowBatch();
                int taken = 0;
                while (taken < quota && rows.nextBatch(batch)) {
                    int rowCount = Math.min(batch.size, quota - taken);
                    for (int r = 0; r < rowCount; r++) {
                        for (ColumnBuffer buffer : buffers) {
                            // `sampled` is the destination row in our own arrays;
                            // `r` is the row inside the current ORC batch.
                            buffer.set(sampled, r, batch);
                        }
                        sampled++;
                    }
                    taken += rowCount;
                }
                nextRow = start + taken;
            }
        }

        List<Column> columns = new ArrayList<>(buffers.size());
        for (ColumnBuffer buffer : buffers) {
            columns.add(buffer.toColumn(sampled));
        }
        return Table.of(columns, totalRows);
    }

    private static boolean usesMillisecondTimestamps(Reader reader) {
        if (!reader.hasMetadataValue(TIMESTAMP_UNIT_KEY)) {
            return false;
        }
        ByteBuffer value = reader.getMetadataValue(TIMESTAMP_UNIT_KEY).duplicate();
        String unit = StandardCharsets.UTF_8.decode(value).toString();
        return "millis".equalsIgnoreCase(unit);
    }

    static ColumnType mapType(TypeDescription type) {
        return switch (type.getCategory()) {
            case BOOLEAN -> ColumnType.booleanType();
            case BYTE, SHORT, INT -> ColumnType.int32();
            case LONG -> ColumnType.int64();
            case DATE -> ColumnType.date();
            // ORC timestamps are nanosecond-capable; micros is the closest
            // type we can represent without losing sub-millisecond values.
            case TIMESTAMP, TIMESTAMP_INSTANT -> ColumnType.timestampMicros();
            case FLOAT -> ColumnType.floatType();
            case DOUBLE -> ColumnType.doubleType();
            case STRING, VARCHAR, CHAR -> ColumnType.string();
            case BINARY -> ColumnType.binary();
            case DECIMAL -> ColumnType.decimal(type.getPrecision(), type.getScale());
            default -> null;
        };
    }

    private record Field(int index, String name, ColumnType type) {
    }

    private static final class ColumnBuffer {

        private final Field field;
        private final BitSet nulls;
        private final Object values;

        private ColumnBuffer(Field field, int maxRows) {
            this.field = field;
            this.nulls = new BitSet(maxRows);
            this.values = switch (field.type().kind()) {
                case BOOLEAN -> new boolean[maxRows];
                case INT32, DATE -> new int[maxRows];
                case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> new long[maxRows];
                case FLOAT -> new float[maxRows];
                case DOUBLE -> new double[maxRows];
                case STRING, BINARY, DECIMAL -> new byte[maxRows][];
            };
        }

        private void set(int row, int batchRow, VectorizedRowBatch batch) {
            ColumnVector vector = batch.cols[field.index()];
            // ORC marks a constant column as repeating and only fills index 0.
            // Indexing with batchRow would read unset entries and, for
            // BytesColumnVector, dereference a null buffer.
            int index = vector.isRepeating ? 0 : batchRow;
            if (vector.isNull[index]) {
                nulls.set(row);
                return;
            }
            switch (field.type().kind()) {
                case BOOLEAN -> ((boolean[]) values)[row] =
                        ((LongColumnVector) vector).vector[index] != 0;
                case INT32, DATE -> ((int[]) values)[row] =
                        (int) ((LongColumnVector) vector).vector[index];
                case INT64 -> ((long[]) values)[row] = ((LongColumnVector) vector).vector[index];
                case TIMESTAMP_MILLIS -> ((long[]) values)[row] =
                        timestampMillis((TimestampColumnVector) vector, index);
                case TIMESTAMP_MICROS -> ((long[]) values)[row] =
                        timestampMicros((TimestampColumnVector) vector, index);
                case FLOAT -> ((float[]) values)[row] =
                        (float) ((DoubleColumnVector) vector).vector[index];
                case DOUBLE -> ((double[]) values)[row] =
                        ((DoubleColumnVector) vector).vector[index];
                case STRING, BINARY -> ((byte[][]) values)[row] =
                        bytes((BytesColumnVector) vector, index);
                case DECIMAL -> ((byte[][]) values)[row] =
                        decimalBytes((DecimalColumnVector) vector, index);
            }
        }

        /**
         * ORC timestamps are zone-less wall clocks. The vector exposes that wall
         * clock as millis in the JVM's default zone, whereas Parquet exposes epoch
         * millis. Interpret the wall clock as UTC so both readers return the same
         * instant regardless of the machine's time zone.
         */
        private static long timestampMillis(TimestampColumnVector timestamps, int index) {
            LocalDateTime wallClock = LocalDateTime.ofInstant(
                    Instant.ofEpochMilli(timestamps.time[index]), ZoneId.systemDefault());
            return wallClock.toInstant(ZoneOffset.UTC).toEpochMilli();
        }

        private static long timestampMicros(TimestampColumnVector timestamps, int index) {
            long seconds = Math.floorDiv(timestamps.time[index], 1_000L);
            LocalDateTime wallClock = LocalDateTime.ofInstant(
                    Instant.ofEpochSecond(seconds, timestamps.nanos[index]), ZoneId.systemDefault());
            Instant utc = wallClock.toInstant(ZoneOffset.UTC);
            return utc.getEpochSecond() * 1_000_000L + utc.getNano() / 1_000L;
        }

        private static byte[] bytes(BytesColumnVector vector, int row) {
            byte[] result = new byte[vector.length[row]];
            System.arraycopy(vector.vector[row], vector.start[row], result, 0, vector.length[row]);
            return result;
        }

        private static byte[] decimalBytes(DecimalColumnVector vector, int row) {
            // HiveDecimal normalizes trailing zeros, so a DECIMAL(18,4) value of
            // 47.5310 may come back with scale 3. Restore the declared scale so
            // the unscaled bytes match the column's logical representation.
            return vector.vector[row].getHiveDecimal().bigDecimalValue()
                    .setScale(vector.scale, java.math.RoundingMode.UNNECESSARY)
                    .unscaledValue().toByteArray();
        }

        private Column toColumn(int rows) {
            BitSet trimmedNulls = new BitSet(rows);
            trimmedNulls.or(nulls);
            if (trimmedNulls.length() > rows) {
                trimmedNulls.clear(rows, trimmedNulls.length());
            }
            return switch (field.type().kind()) {
                case BOOLEAN -> Column.booleans(field.name(), field.type(),
                        java.util.Arrays.copyOf((boolean[]) values, rows), trimmedNulls);
                case INT32, DATE -> Column.ints(field.name(), field.type(),
                        java.util.Arrays.copyOf((int[]) values, rows), trimmedNulls);
                case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> Column.longs(field.name(), field.type(),
                        java.util.Arrays.copyOf((long[]) values, rows), trimmedNulls);
                case FLOAT -> Column.floats(field.name(), field.type(),
                        java.util.Arrays.copyOf((float[]) values, rows), trimmedNulls);
                case DOUBLE -> Column.doubles(field.name(), field.type(),
                        java.util.Arrays.copyOf((double[]) values, rows), trimmedNulls);
                case STRING, BINARY, DECIMAL -> Column.binaries(field.name(), field.type(),
                        java.util.Arrays.copyOf((byte[][]) values, rows), trimmedNulls);
            };
        }
    }
}
