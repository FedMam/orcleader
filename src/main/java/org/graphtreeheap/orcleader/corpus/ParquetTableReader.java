package org.graphtreeheap.orcleader.corpus;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.ColumnType;
import org.graphtreeheap.orcleader.table.Table;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.logging.Logger;

/**
 * Samples a Parquet file by reading complete row groups spread across the file
 * and taking a bounded number of rows from each. Reading row groups (rather than
 * skipping to random rows) keeps every sample contiguous, so dictionary and
 * delta statistics are not artifacts of random access.
 */
public final class ParquetTableReader {

    private static final Logger LOG = Logger.getLogger(ParquetTableReader.class.getName());
    private static final long DEFAULT_MAX_ROW_GROUP_BYTES = 128L * 1024 * 1024;

    private ParquetTableReader() {
    }

    public static Table read(Path path, SampleSpec sample, List<String> selectedColumns) throws IOException {
        return read(path, sample, selectedColumns, DEFAULT_MAX_ROW_GROUP_BYTES);
    }

    /** Rejects oversized selected chunks before loading a row group into memory. */
    public static Table read(Path path, SampleSpec sample, List<String> selectedColumns,
                             long maxRowGroupBytes) throws IOException {
        return read(path, sample, selectedColumns, maxRowGroupBytes, null);
    }

    public static void scan(Path path, List<String> columns, TableConsumer sink) throws IOException {
        scan(path, columns, DEFAULT_MAX_ROW_GROUP_BYTES, sink);
    }

    public static void scan(Path path, List<String> columns, long maxRowGroupBytes, TableConsumer sink) throws IOException {
        read(path, new SampleSpec(1024, 1), columns, maxRowGroupBytes, Objects.requireNonNull(sink));
    }

    public static void scan(Path path, List<String> columns, long maxRowGroupBytes, long maxBatchBytes, TableConsumer sink) throws IOException {
        read(path, new SampleSpec(1024, 1), columns, maxRowGroupBytes, Objects.requireNonNull(sink), maxBatchBytes);
    }

    private static Table read(Path path, SampleSpec sample, List<String> selectedColumns,
                              long maxRowGroupBytes, TableConsumer sink) throws IOException {
        return read(path, sample, selectedColumns, maxRowGroupBytes, sink, Long.MAX_VALUE);
    }

    private static Table read(Path path, SampleSpec sample, List<String> selectedColumns,
                              long maxRowGroupBytes, TableConsumer sink, long maxBatchBytes) throws IOException {
        Objects.requireNonNull(path, "path");
        if (maxRowGroupBytes < 1) {
            throw new IllegalArgumentException("maxRowGroupBytes must be positive");
        }
        Configuration conf = new Configuration();
        org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(path.toAbsolutePath().toString());
        try (ParquetFileReader file = ParquetFileReader.open(HadoopInputFile.fromPath(hadoopPath, conf))) {
            MessageType schema = file.getFooter().getFileMetaData().getSchema();
            List<Field> fields = selectFields(schema, selectedColumns);
            if (fields.isEmpty()) {
                throw new IOException("no readable flat columns in " + path);
            }
            MessageType projection = new MessageType(schema.getName(),
                    fields.stream().map(field -> (Type) field.primitive()).toList());
            file.setRequestedSchema(projection);

            long header = 64L * fields.size(), minimumRow = 16L * fields.size();
            if (maxBatchBytes < header + minimumRow) throw new IOException("decoded batch cannot fit byte budget");
            int maxRows = sink == null ? sample.maxRows() : (int) Math.min(sample.maxRows(), (maxBatchBytes - header) / minimumRow);
            long payload = header;
            List<ColumnBuffer> buffers = new ArrayList<>(fields.size());
            for (Field field : fields) {
                buffers.add(new ColumnBuffer(field, maxRows));
            }

            List<BlockMetaData> rowGroups = file.getRowGroups();
            Set<Integer> chosen = chooseGroups(rowGroups.size(), sink == null ? sample.windows() : Integer.MAX_VALUE);
            MessageColumnIO columnIO = new ColumnIOFactory().getColumnIO(projection);

            List<Integer> windowStarts = new ArrayList<>();
            List<org.graphtreeheap.orcleader.table.SampleWindow> positions = new ArrayList<>();
            long[] groupOffsets = new long[rowGroups.size()];
            for (int i = 1; i < rowGroups.size(); i++) {
                groupOffsets[i] = groupOffsets[i - 1] + rowGroups.get(i - 1).getRowCount();
            }
            int sampled = 0;
            int currentGroup = 0;
            int window = 0;
            for (int groupIndex : chosen) {
                int quota = sink == null ? sample.rowsPerWindow(window++, chosen.size()) : maxRows;
                if (quota == 0) {
                    continue;
                }
                while (currentGroup < groupIndex) {
                    file.skipNextRowGroup();
                    currentGroup++;
                }
                long remaining = maxRowGroupBytes;
                for (var chunk : rowGroups.get(groupIndex).getColumns()) {
                    if (projection.containsField(chunk.getPath().toArray()[0])) {
                        long bytes = Math.max(chunk.getTotalSize(), chunk.getTotalUncompressedSize());
                        if (bytes < 0 || bytes > remaining) {
                            throw new IOException("selected Parquet row group exceeds "
                                    + maxRowGroupBytes + " byte limit: " + groupIndex);
                        }
                        remaining -= bytes;
                    }
                }
                PageReadStore pages = file.readNextRowGroup();
                currentGroup++;
                if (pages == null) {
                    break;
                }
                try (pages) {
                    RecordReader<Group> rows = columnIO.getRecordReader(pages, new GroupRecordConverter(projection));
                    long groupRows = pages.getRowCount();
                    long take = sink == null ? Math.min(quota, groupRows) : groupRows;
                    int windowStart = sampled;
                    for (long r = 0; r < take; r++) {
                        Group group = rows.read();
                        if (group == null) {
                            break;
                        }
                        if (sink != null && maxBatchBytes != Long.MAX_VALUE) {
                            long rowBytes = minimumRow;
                            for (Field field : fields) {
                                if (group.getFieldRepetitionCount(field.index()) != 0 && (field.primitive().getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.BINARY
                                        || field.primitive().getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)) {
                                    rowBytes = Math.addExact(rowBytes, 24L + group.getBinary(field.index(), 0).length());
                                } else if (group.getFieldRepetitionCount(field.index()) != 0 && field.type().isDecimal()) {
                                    rowBytes = Math.addExact(rowBytes, 40L);
                                }
                            }
                            if (rowBytes > maxBatchBytes - header) throw new IOException("decoded row exceeds batch byte budget");
                            if (rowBytes > maxBatchBytes - payload) {
                                List<Column> batch = new ArrayList<>();
                                for (ColumnBuffer buffer : buffers) batch.add(buffer.toColumn(sampled));
                                sink.accept(Table.of(batch)); sampled = 0; payload = header;
                                for (ColumnBuffer buffer : buffers) buffer.reset();
                            }
                            payload += rowBytes;
                        }
                        for (ColumnBuffer buffer : buffers) {
                            buffer.set(sampled, group);
                        }
                        sampled++;
                        if (sink != null && sampled == maxRows) {
                            List<Column> batch = new ArrayList<>();
                            for (ColumnBuffer buffer : buffers) batch.add(buffer.toColumn(sampled));
                            sink.accept(Table.of(batch));
                            sampled = 0; payload = header;
                            for (ColumnBuffer buffer : buffers) buffer.reset();
                        }
                    }
                    if (sink == null && sampled > windowStart) {
                        windowStarts.add(windowStart);
                        positions.add(new org.graphtreeheap.orcleader.table.SampleWindow(windowStart,
                                sampled - windowStart, groupOffsets[groupIndex], -1, groupIndex, "parquet-row-group"));
                    }
                }
            }

            List<Column> columns = new ArrayList<>(buffers.size());
            for (ColumnBuffer buffer : buffers) {
                columns.add(buffer.toColumn(sampled));
            }
            if (sink != null) {
                if (sampled > 0 || rowGroups.stream().mapToLong(BlockMetaData::getRowCount).sum() == 0) {
                    sink.accept(Table.of(columns));
                }
                return null;
            }
            return Table.of(columns, file.getFooter().getBlocks().stream()
                    .mapToLong(BlockMetaData::getRowCount).sum(), windowStarts).withSampleWindows(positions);
        }
    }

    private static List<Field> selectFields(MessageType schema, List<String> selectedColumns) {
        Set<String> wanted = selectedColumns == null || selectedColumns.isEmpty()
                ? null : new LinkedHashSet<>(selectedColumns);
        List<Field> fields = new ArrayList<>();
        for (int i = 0; i < schema.getFieldCount(); i++) {
            Type type = schema.getType(i);
            if (!type.isPrimitive()) {
                LOG.warning("skipping nested column '" + type.getName() + "' (not supported by the M0 harness)");
                continue;
            }
            if (type.getRepetition() == Type.Repetition.REPEATED) {
                LOG.warning("skipping repeated column '" + type.getName() + "' (not supported by the M0 harness)");
                continue;
            }
            if (wanted != null && !wanted.contains(type.getName())) {
                continue;
            }
            PrimitiveType primitive = type.asPrimitiveType();
            ColumnType columnType = mapType(primitive);
            if (columnType == null) {
                LOG.warning("skipping column '" + type.getName() + "' of unsupported type " + primitive);
                continue;
            }
            fields.add(new Field(fields.size(), type.getName(), primitive, columnType));
        }
        return fields;
    }

    /** Maps supported flat value types; returns null when decoding is unsupported. */
    public static ColumnType mapType(PrimitiveType primitive) {
        LogicalTypeAnnotation logical = primitive.getLogicalTypeAnnotation();
        return switch (primitive.getPrimitiveTypeName()) {
            case BOOLEAN -> ColumnType.booleanType();
            case INT32 -> {
                if (logical instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation) {
                    yield ColumnType.date();
                }
                if (logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimal) {
                    yield ColumnType.decimal(decimal.getPrecision(), decimal.getScale());
                }
                yield ColumnType.int32();
            }
            case INT64 -> {
                if (logical instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation timestamp) {
                    yield switch (timestamp.getUnit()) {
                        case MILLIS -> ColumnType.timestampMillis();
                        case MICROS -> ColumnType.timestampMicros();
                        case NANOS -> null;
                    };
                }
                if (logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimal) {
                    yield ColumnType.decimal(decimal.getPrecision(), decimal.getScale());
                }
                yield ColumnType.int64();
            }
            case FLOAT -> ColumnType.floatType();
            case DOUBLE -> ColumnType.doubleType();
            case BINARY, FIXED_LEN_BYTE_ARRAY -> {
                if (logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimal) {
                    yield ColumnType.decimal(decimal.getPrecision(), decimal.getScale());
                }
                if (logical instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation
                        || logical instanceof LogicalTypeAnnotation.EnumLogicalTypeAnnotation
                        || logical instanceof LogicalTypeAnnotation.JsonLogicalTypeAnnotation
                        || logical instanceof LogicalTypeAnnotation.BsonLogicalTypeAnnotation) {
                    yield ColumnType.string();
                }
                yield ColumnType.binary();
            }
            case INT96 -> null;
        };
    }

    private static Set<Integer> chooseGroups(int groupCount, int windows) {
        if (groupCount == 0) {
            return Set.of();
        }
        int effective = Math.min(windows, groupCount);
        Set<Integer> chosen = new LinkedHashSet<>();
        for (int w = 0; w < effective; w++) {
            chosen.add((int) ((long) w * groupCount / effective));
        }
        return chosen;
    }

    private record Field(int index, String name, PrimitiveType primitive, ColumnType type) {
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

        private void reset() {
            nulls.clear();
            if (values instanceof byte[][] arrays) java.util.Arrays.fill(arrays, null);
        }

        private void set(int row, Group group) {
            int index = field.index();
            if (group.getFieldRepetitionCount(index) == 0) {
                nulls.set(row);
                if (values instanceof byte[][] arrays) arrays[row] = null;
                return;
            }
            switch (field.type().kind()) {
                case BOOLEAN -> ((boolean[]) values)[row] = group.getBoolean(index, 0);
                case INT32, DATE -> ((int[]) values)[row] = group.getInteger(index, 0);
                case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> ((long[]) values)[row] = group.getLong(index, 0);
                case FLOAT -> ((float[]) values)[row] = group.getFloat(index, 0);
                case DOUBLE -> ((double[]) values)[row] = group.getDouble(index, 0);
                case STRING, BINARY -> ((byte[][]) values)[row] = group.getBinary(index, 0).getBytes();
                case DECIMAL -> ((byte[][]) values)[row] = decimalBytes(group, index);
            }
        }

        private byte[] decimalBytes(Group group, int index) {
            // DECIMAL may be stored as FIXED_LEN_BYTE_ARRAY, whose bytes carry
            // sign-extension padding. Canonicalize to the minimal two's
            // complement form so equal numbers compare equal regardless of the
            // physical representation.
            return switch (field.primitive().getPrimitiveTypeName()) {
                case INT32 -> BigInteger.valueOf(group.getInteger(index, 0)).toByteArray();
                case INT64 -> BigInteger.valueOf(group.getLong(index, 0)).toByteArray();
                default -> new BigInteger(group.getBinary(index, 0).getBytes()).toByteArray();
            };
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
