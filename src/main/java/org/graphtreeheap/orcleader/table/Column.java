package org.graphtreeheap.orcleader.table;

import java.util.Arrays;
import java.util.BitSet;
import java.util.Objects;

/**
 * One column of a sampled table.
 *
 * <p>Values are stored in primitive arrays (or a {@code byte[][]}) so that a
 * 1000-column sample does not turn into millions of boxed objects. {@code null}
 * is tracked in a {@link BitSet} independently of the values, which mirrors how
 * Parquet/ORC store definition levels.
 */
public final class Column {

    private final String name;
    private final ColumnType type;
    private final int size;
    private final BitSet nulls;
    private final Object values;

    private Column(String name, ColumnType type, int size, BitSet nulls, Object values) {
        this.name = Objects.requireNonNull(name, "name");
        this.type = Objects.requireNonNull(type, "type");
        if (size < 0) {
            throw new IllegalArgumentException("negative size: " + size);
        }
        this.size = size;
        this.nulls = Objects.requireNonNull(nulls, "nulls");
        this.values = Objects.requireNonNull(values, "values");
    }

    public static Column ints(String name, ColumnType type, int[] values, BitSet nulls) {
        requireKind(type, ColumnType.Kind.INT32, ColumnType.Kind.DATE);
        return new Column(name, type, values.length, nulls, values);
    }

    public static Column longs(String name, ColumnType type, long[] values, BitSet nulls) {
        requireKind(type, ColumnType.Kind.INT64, ColumnType.Kind.TIMESTAMP_MILLIS,
                ColumnType.Kind.TIMESTAMP_MICROS);
        return new Column(name, type, values.length, nulls, values);
    }

    public static Column floats(String name, ColumnType type, float[] values, BitSet nulls) {
        requireKind(type, ColumnType.Kind.FLOAT);
        return new Column(name, type, values.length, nulls, values);
    }

    public static Column doubles(String name, ColumnType type, double[] values, BitSet nulls) {
        requireKind(type, ColumnType.Kind.DOUBLE);
        return new Column(name, type, values.length, nulls, values);
    }

    public static Column booleans(String name, ColumnType type, boolean[] values, BitSet nulls) {
        requireKind(type, ColumnType.Kind.BOOLEAN);
        return new Column(name, type, values.length, nulls, values);
    }

    public static Column binaries(String name, ColumnType type, byte[][] values, BitSet nulls) {
        requireKind(type, ColumnType.Kind.STRING, ColumnType.Kind.BINARY, ColumnType.Kind.DECIMAL);
        return new Column(name, type, values.length, nulls, values);
    }

    /** Concatenates bounded batches without boxing their primitive values. */
    public static Column concatenate(java.util.List<Column> columns) {
        Column first = columns.get(0);
        int size = 0;
        for (Column column : columns) {
            if (!first.name.equals(column.name) || !first.type.equals(column.type)) {
                throw new IllegalArgumentException("batch schema changed");
            }
            size = Math.addExact(size, column.size);
        }
        Object values = java.lang.reflect.Array.newInstance(first.values.getClass().getComponentType(), size);
        BitSet nulls = new BitSet(size);
        int offset = 0;
        for (Column column : columns) {
            System.arraycopy(column.values, 0, values, offset, column.size);
            for (int row = column.nulls.nextSetBit(0); row >= 0; row = column.nulls.nextSetBit(row + 1)) {
                nulls.set(offset + row);
            }
            offset += column.size;
        }
        return new Column(first.name, first.type, size, nulls, values);
    }

    /** Conservative payload/accounting estimate for bounded small-table experiments. */
    public long retainedBytes() {
        return 64L + payloadBytes();
    }

    /** Payload accounting without the fixed per-column header. */
    public long payloadBytes() {
        long bytes = size * 16L;
        if (values instanceof byte[][] arrays) for (byte[] value : arrays) {
            if (value != null) bytes = Math.addExact(bytes, 24L + value.length);
        }
        return bytes;
    }

    public long rowPayloadBytes(int row) {
        return 16L + (type.isByteArray() && !isNull(row) ? 24L + bytesValue(row).length : 0L);
    }

    private static void requireKind(ColumnType type, ColumnType.Kind... allowed) {
        for (ColumnType.Kind kind : allowed) {
            if (type.kind() == kind) {
                return;
            }
        }
        throw new IllegalArgumentException("type " + type + " cannot back this column kind");
    }

    public String name() {
        return name;
    }

    public ColumnType type() {
        return type;
    }

    public int size() {
        return size;
    }

    public boolean hasNulls() {
        return !nulls.isEmpty();
    }

    public int nullCount() {
        return nulls.cardinality();
    }

    public boolean isNull(int row) {
        return nulls.get(row);
    }

    public BitSet nulls() {
        return (BitSet) nulls.clone();
    }

    public int intValue(int row) {
        return ((int[]) values)[row];
    }

    public long longValue(int row) {
        return ((long[]) values)[row];
    }

    public float floatValue(int row) {
        return ((float[]) values)[row];
    }

    public double doubleValue(int row) {
        return ((double[]) values)[row];
    }

    public boolean booleanValue(int row) {
        return ((boolean[]) values)[row];
    }

    public byte[] bytesValue(int row) {
        return ((byte[][]) values)[row];
    }

    /**
     * Boxed accessor used by the ORC writer and by round-trip verification.
     * Returns {@code null} for a null cell.
     */
    public Object value(int row) {
        if (isNull(row)) {
            return null;
        }
        return switch (type.kind()) {
            case BOOLEAN -> booleanValue(row);
            case INT32, DATE -> intValue(row);
            case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> longValue(row);
            case FLOAT -> floatValue(row);
            case DOUBLE -> doubleValue(row);
            case STRING, BINARY, DECIMAL -> bytesValue(row);
        };
    }

    /**
     * Returns a copy of the value arrays so callers cannot mutate the column.
     */
    public Column copy() {
        Object copy = switch (type.kind()) {
            case BOOLEAN -> ((boolean[]) values).clone();
            case INT32, DATE -> ((int[]) values).clone();
            case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> ((long[]) values).clone();
            case FLOAT -> ((float[]) values).clone();
            case DOUBLE -> ((double[]) values).clone();
            case STRING, BINARY, DECIMAL -> cloneBytes((byte[][]) values);
        };
        return new Column(name, type, size, (BitSet) nulls.clone(), copy);
    }

    /** Copies a contiguous range; binary cells remain shared read-only values. */
    public Column slice(int from, int to) {
        Objects.checkFromToIndex(from, to, size);
        Object selected = switch (type.kind()) {
            case BOOLEAN -> Arrays.copyOfRange((boolean[]) values, from, to);
            case INT32, DATE -> Arrays.copyOfRange((int[]) values, from, to);
            case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> Arrays.copyOfRange((long[]) values, from, to);
            case FLOAT -> Arrays.copyOfRange((float[]) values, from, to);
            case DOUBLE -> Arrays.copyOfRange((double[]) values, from, to);
            case STRING, BINARY, DECIMAL -> Arrays.copyOfRange((byte[][]) values, from, to);
        };
        return new Column(name, type, to - from, nulls.get(from, to), selected);
    }

    private static byte[][] cloneBytes(byte[][] source) {
        byte[][] result = new byte[source.length][];
        for (int i = 0; i < source.length; i++) {
            result[i] = source[i] == null ? null : source[i].clone();
        }
        return result;
    }

    @Override
    public String toString() {
        return "Column{" + name + " " + type + " rows=" + size + " nulls=" + nullCount() + "}";
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof Column that)) {
            return false;
        }
        if (!name.equals(that.name) || !type.equals(that.type) || size != that.size) {
            return false;
        }
        if (!nulls.equals(that.nulls)) {
            return false;
        }
        return valuesEqual(that);
    }

    /**
     * Compares the non-null cells only. The value arrays under a NULL cell are
     * unspecified: readers leave the default there, while a hand-built fixture
     * may leave anything. Equality must follow the logical table, not the
     * bytes hiding behind a definition level.
     */
    private boolean valuesEqual(Column that) {
        return switch (type.kind()) {
            case BOOLEAN -> {
                boolean[] a = (boolean[]) values;
                boolean[] b = (boolean[]) that.values;
                for (int i = 0; i < size; i++) {
                    if (!nulls.get(i) && a[i] != b[i]) {
                        yield false;
                    }
                }
                yield true;
            }
            case INT32, DATE -> {
                int[] a = (int[]) values;
                int[] b = (int[]) that.values;
                for (int i = 0; i < size; i++) {
                    if (!nulls.get(i) && a[i] != b[i]) {
                        yield false;
                    }
                }
                yield true;
            }
            case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> {
                long[] a = (long[]) values;
                long[] b = (long[]) that.values;
                for (int i = 0; i < size; i++) {
                    if (!nulls.get(i) && a[i] != b[i]) {
                        yield false;
                    }
                }
                yield true;
            }
            case FLOAT -> {
                float[] a = (float[]) values;
                float[] b = (float[]) that.values;
                for (int i = 0; i < size; i++) {
                    if (!nulls.get(i)
                            && Float.floatToRawIntBits(a[i]) != Float.floatToRawIntBits(b[i])) {
                        yield false;
                    }
                }
                yield true;
            }
            case DOUBLE -> {
                double[] a = (double[]) values;
                double[] b = (double[]) that.values;
                for (int i = 0; i < size; i++) {
                    if (!nulls.get(i)
                            && Double.doubleToRawLongBits(a[i]) != Double.doubleToRawLongBits(b[i])) {
                        yield false;
                    }
                }
                yield true;
            }
            case STRING, BINARY -> {
                byte[][] a = (byte[][]) values;
                byte[][] b = (byte[][]) that.values;
                for (int i = 0; i < size; i++) {
                    if (!nulls.get(i) && !Arrays.equals(a[i], b[i])) {
                        yield false;
                    }
                }
                yield true;
            }
            case DECIMAL -> {
                // DECIMAL values are unscaled integers. Compare numerically:
                // INT64/BINARY Parquet encodings and ORC may differ only in
                // sign-extension padding.
                byte[][] a = (byte[][]) values;
                byte[][] b = (byte[][]) that.values;
                for (int i = 0; i < size; i++) {
                    if (!nulls.get(i)
                            && !new java.math.BigInteger(a[i]).equals(new java.math.BigInteger(b[i]))) {
                        yield false;
                    }
                }
                yield true;
            }
        };
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, type, size, nulls);
    }
}
