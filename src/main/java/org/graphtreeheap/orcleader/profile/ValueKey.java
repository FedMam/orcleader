package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.ColumnType;

import java.math.BigInteger;
import java.util.Arrays;

/**
 * A column value in a form that can be hashed and compared for equality.
 *
 * <p>The profiler keeps a bounded frequency sketch per column, so this object
 * is allocated for every non-null sampled value. Primitive values stay in a
 * single {@code long}; byte-array values keep a reference to the column's own
 * bytes instead of copying them.
 */
final class ValueKey {

    static final byte LONG = 0;
    static final byte FLOAT = 1;
    static final byte DOUBLE = 2;
    static final byte BOOLEAN = 3;
    static final byte BYTES = 4;

    private final byte kind;
    private final long bits;
    private final byte[] bytes;
    private final int hash;

    private ValueKey(byte kind, long bits, byte[] bytes) {
        this.kind = kind;
        this.bits = bits;
        this.bytes = bytes;
        this.hash = kind == BYTES ? Arrays.hashCode(bytes) : Long.hashCode(bits + kind);
    }

    static ValueKey of(Column column, int row) {
        ColumnType type = column.type();
        return switch (type.kind()) {
            case BOOLEAN -> ofBoolean(column.booleanValue(row));
            case INT32, DATE -> ofLong(column.intValue(row));
            case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> ofLong(column.longValue(row));
            case FLOAT -> ofFloat(column.floatValue(row));
            case DOUBLE -> ofDouble(column.doubleValue(row));
            case STRING, BINARY -> ofBytes(column.bytesValue(row));
            case DECIMAL -> ofDecimal(column.bytesValue(row));
        };
    }

    static ValueKey ofLong(long value) {
        return new ValueKey(LONG, value, null);
    }

    static ValueKey ofFloat(float value) {
        return new ValueKey(FLOAT, Float.floatToRawIntBits(value), null);
    }

    static ValueKey ofDouble(double value) {
        return new ValueKey(DOUBLE, Double.doubleToRawLongBits(value), null);
    }

    static ValueKey ofBoolean(boolean value) {
        return new ValueKey(BOOLEAN, value ? 1 : 0, null);
    }

    static ValueKey ofBytes(byte[] value) {
        return new ValueKey(BYTES, 0, value);
    }

    static ValueKey ofDecimal(byte[] value) {
        return new ValueKey(BYTES, 0, new BigInteger(value).toByteArray());
    }

    byte kind() {
        return kind;
    }

    long longValue() {
        return bits;
    }

    float floatValue() {
        return Float.intBitsToFloat((int) bits);
    }

    double doubleValue() {
        return Double.longBitsToDouble(bits);
    }

    boolean booleanValue() {
        return bits != 0;
    }

    byte[] bytesValue() {
        return bytes;
    }

    long hash64() {
        return switch (kind) {
            case BYTES -> Hashing.hash64(bytes);
            case FLOAT -> Hashing.mix64(bits ^ 0x9e3779b97f4a7c15L);
            case DOUBLE -> Hashing.mix64(bits ^ 0xc2b2ae3d27d4eb4fL);
            case BOOLEAN -> Hashing.mix64(bits ^ 0x165667b19e3779f9L);
            default -> Hashing.mix64(bits);
        };
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof ValueKey that)) {
            return false;
        }
        if (kind != that.kind) {
            return false;
        }
        return kind == BYTES ? Arrays.equals(bytes, that.bytes) : bits == that.bits;
    }

    @Override
    public int hashCode() {
        return hash;
    }
}
