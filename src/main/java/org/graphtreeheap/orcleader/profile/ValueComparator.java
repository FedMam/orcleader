package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.table.ColumnType;

import java.math.BigInteger;

/**
 * Ordering for profiler values. Returns {@link #UNORDERED} when a comparison is
 * undefined (NaN), so sortedness does not pretend that NaN has a place.
 */
final class ValueComparator {

    static final int UNORDERED = Integer.MIN_VALUE;

    private ValueComparator() {
    }

    static int compare(ColumnType type, ValueKey a, ValueKey b) {
        return switch (type.kind()) {
            case BOOLEAN -> Boolean.compare(a.booleanValue(), b.booleanValue());
            case INT32, INT64, DATE, TIMESTAMP_MILLIS, TIMESTAMP_MICROS ->
                    Long.compare(a.longValue(), b.longValue());
            case FLOAT -> {
                float left = a.floatValue();
                float right = b.floatValue();
                if (Float.isNaN(left) || Float.isNaN(right)) {
                    yield UNORDERED;
                }
                yield Float.compare(left, right);
            }
            case DOUBLE -> {
                double left = a.doubleValue();
                double right = b.doubleValue();
                if (Double.isNaN(left) || Double.isNaN(right)) {
                    yield UNORDERED;
                }
                yield Double.compare(left, right);
            }
            case STRING, BINARY -> compareUnsigned(a.bytesValue(), b.bytesValue());
            case DECIMAL -> new BigInteger(a.bytesValue()).compareTo(new BigInteger(b.bytesValue()));
        };
    }

    /** Lexicographic unsigned byte order, matching the usual string/binary sort. */
    static int compareUnsigned(byte[] a, byte[] b) {
        int length = Math.min(a.length, b.length);
        for (int i = 0; i < length; i++) {
            int left = a[i] & 0xff;
            int right = b[i] & 0xff;
            if (left != right) {
                return Integer.compare(left, right);
            }
        }
        return Integer.compare(a.length, b.length);
    }
}
