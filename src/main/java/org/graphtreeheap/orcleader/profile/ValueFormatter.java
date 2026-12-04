package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.table.ColumnType;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;

/** Human-readable rendering of a {@link ValueKey} for profiles and reports. */
final class ValueFormatter {

    private ValueFormatter() {
    }

    static String format(ColumnType type, ValueKey value) {
        return format(type, value, 160);
    }

    static String format(ColumnType type, ValueKey value, int maxLength) {
        String text = switch (type.kind()) {
            case BOOLEAN -> Boolean.toString(value.booleanValue());
            case INT32 -> Long.toString(value.longValue());
            case DATE -> LocalDate.ofEpochDay(value.longValue()).toString();
            case INT64 -> Long.toString(value.longValue());
            case TIMESTAMP_MILLIS -> Instant.ofEpochMilli(value.longValue()).toString();
            case TIMESTAMP_MICROS -> {
                long micros = value.longValue();
                long seconds = Math.floorDiv(micros, 1_000_000L);
                long nanos = Math.floorMod(micros, 1_000_000L) * 1_000L;
                yield Instant.ofEpochSecond(seconds, nanos).toString();
            }
            case FLOAT -> Float.toString(value.floatValue());
            case DOUBLE -> Double.toString(value.doubleValue());
            case STRING -> new String(value.bytesValue(), StandardCharsets.UTF_8);
            case BINARY -> hex(value.bytesValue());
            case DECIMAL -> new BigDecimal(new BigInteger(value.bytesValue()), type.scale()).toPlainString();
        };
        return truncate(text, maxLength);
    }

    static String hex(byte[] bytes) {
        StringBuilder out = new StringBuilder(2 + bytes.length * 2);
        out.append("0x");
        for (byte b : bytes) {
            out.append(Character.forDigit((b >>> 4) & 0xf, 16));
            out.append(Character.forDigit(b & 0xf, 16));
        }
        return out.toString();
    }

    static String truncate(String text, int maxLength) {
        if (text.length() <= maxLength) {
            return text;
        }
        return text.substring(0, Math.max(0, maxLength - 3)) + "...";
    }
}
