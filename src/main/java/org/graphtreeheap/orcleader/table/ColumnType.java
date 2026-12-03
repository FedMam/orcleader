package org.graphtreeheap.orcleader.table;

import java.util.Objects;

/**
 * The logical type of a column as the harness understands it.
 *
 * <p>The set is deliberately small: it covers the physical types that both
 * Parquet and ORC can write and that drive the encoding decision. Nested
 * columns are not modelled yet (readers skip them and report it).
 */
public record ColumnType(Kind kind, int precision, int scale) {

    public enum Kind {
        BOOLEAN,
        INT32,
        INT64,
        FLOAT,
        DOUBLE,
        STRING,
        BINARY,
        DATE,
        TIMESTAMP_MILLIS,
        TIMESTAMP_MICROS,
        DECIMAL
    }

    public ColumnType {
        Objects.requireNonNull(kind, "kind");
        if (kind == Kind.DECIMAL) {
            if (precision < 1 || precision > 38) {
                throw new IllegalArgumentException("decimal precision must be in [1, 38]: " + precision);
            }
            if (scale < 0 || scale > precision) {
                throw new IllegalArgumentException("decimal scale must be in [0, precision]: " + scale);
            }
        } else if (precision != 0 || scale != 0) {
            throw new IllegalArgumentException("precision/scale only apply to DECIMAL");
        }
    }

    private static final ColumnType BOOLEAN = new ColumnType(Kind.BOOLEAN, 0, 0);
    private static final ColumnType INT32 = new ColumnType(Kind.INT32, 0, 0);
    private static final ColumnType INT64 = new ColumnType(Kind.INT64, 0, 0);
    private static final ColumnType FLOAT = new ColumnType(Kind.FLOAT, 0, 0);
    private static final ColumnType DOUBLE = new ColumnType(Kind.DOUBLE, 0, 0);
    private static final ColumnType STRING = new ColumnType(Kind.STRING, 0, 0);
    private static final ColumnType BINARY = new ColumnType(Kind.BINARY, 0, 0);
    private static final ColumnType DATE = new ColumnType(Kind.DATE, 0, 0);
    private static final ColumnType TIMESTAMP_MILLIS = new ColumnType(Kind.TIMESTAMP_MILLIS, 0, 0);
    private static final ColumnType TIMESTAMP_MICROS = new ColumnType(Kind.TIMESTAMP_MICROS, 0, 0);

    public static ColumnType booleanType() {
        return BOOLEAN;
    }

    public static ColumnType int32() {
        return INT32;
    }

    public static ColumnType int64() {
        return INT64;
    }

    public static ColumnType floatType() {
        return FLOAT;
    }

    public static ColumnType doubleType() {
        return DOUBLE;
    }

    public static ColumnType string() {
        return STRING;
    }

    public static ColumnType binary() {
        return BINARY;
    }

    public static ColumnType date() {
        return DATE;
    }

    public static ColumnType timestampMillis() {
        return TIMESTAMP_MILLIS;
    }

    public static ColumnType timestampMicros() {
        return TIMESTAMP_MICROS;
    }

    public static ColumnType decimal(int precision, int scale) {
        return new ColumnType(Kind.DECIMAL, precision, scale);
    }

    public boolean isDecimal() {
        return kind == Kind.DECIMAL;
    }

    public boolean isInteger() {
        return kind == Kind.INT32 || kind == Kind.INT64 || kind == Kind.DATE;
    }

    public boolean isFloatingPoint() {
        return kind == Kind.FLOAT || kind == Kind.DOUBLE;
    }

    public boolean isByteArray() {
        return kind == Kind.STRING || kind == Kind.BINARY || kind == Kind.DECIMAL;
    }

    public boolean isTimestamp() {
        return kind == Kind.TIMESTAMP_MILLIS || kind == Kind.TIMESTAMP_MICROS;
    }

    @Override
    public String toString() {
        if (isDecimal()) {
            return "DECIMAL(" + precision + "," + scale + ")";
        }
        return kind.name();
    }
}
