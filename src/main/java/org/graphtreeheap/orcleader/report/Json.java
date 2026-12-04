package org.graphtreeheap.orcleader.report;

import java.util.Iterator;
import java.util.Locale;
import java.util.Map;

/**
 * Minimal JSON serializer for the report layer.
 *
 * <p>The project has no JSON dependency and the reports are built from maps,
 * lists and scalars, so a small deterministic serializer is enough. Non-finite
 * doubles are written as strings because JSON has no NaN/Infinity literals.
 */
public final class Json {

    private Json() {
    }

    public static String pretty(Object value) {
        StringBuilder out = new StringBuilder();
        write(out, value, 0, true);
        out.append('\n');
        return out.toString();
    }

    public static String compact(Object value) {
        StringBuilder out = new StringBuilder();
        write(out, value, 0, false);
        return out.toString();
    }

    public static String quote(String value) {
        StringBuilder out = new StringBuilder(value.length() + 2);
        quote(out, value);
        return out.toString();
    }

    private static void write(StringBuilder out, Object value, int indent, boolean pretty) {
        if (value == null) {
            out.append("null");
        } else if (value instanceof String text) {
            quote(out, text);
        } else if (value instanceof Boolean || value instanceof Integer
                || value instanceof Long || value instanceof Short || value instanceof Byte) {
            out.append(value);
        } else if (value instanceof Double number) {
            appendDouble(out, number);
        } else if (value instanceof Float number) {
            appendDouble(out, number.doubleValue());
        } else if (value instanceof Number number) {
            out.append(number);
        } else if (value instanceof Enum<?> enumeration) {
            quote(out, enumeration.name());
        } else if (value instanceof Map<?, ?> map) {
            writeMap(out, map, indent, pretty);
        } else if (value instanceof Iterable<?> iterable) {
            writeIterable(out, iterable, indent, pretty);
        } else {
            quote(out, value.toString());
        }
    }

    private static void appendDouble(StringBuilder out, double number) {
        if (Double.isNaN(number)) {
            quote(out, "NaN");
        } else if (number == Double.POSITIVE_INFINITY) {
            quote(out, "Infinity");
        } else if (number == Double.NEGATIVE_INFINITY) {
            quote(out, "-Infinity");
        } else {
            out.append(number);
        }
    }

    private static void writeMap(StringBuilder out, Map<?, ?> map, int indent, boolean pretty) {
        out.append('{');
        Iterator<? extends Map.Entry<?, ?>> entries = map.entrySet().iterator();
        if (!entries.hasNext()) {
            out.append('}');
            return;
        }
        if (pretty) {
            out.append('\n');
        }
        while (entries.hasNext()) {
            Map.Entry<?, ?> entry = entries.next();
            if (pretty) {
                indent(out, indent + 1);
            }
            quote(out, String.valueOf(entry.getKey()));
            out.append(':');
            if (pretty) {
                out.append(' ');
            }
            write(out, entry.getValue(), indent + 1, pretty);
            if (entries.hasNext()) {
                out.append(',');
            }
            if (pretty) {
                out.append('\n');
            }
        }
        if (pretty) {
            indent(out, indent);
        }
        out.append('}');
    }

    private static void writeIterable(StringBuilder out, Iterable<?> values, int indent, boolean pretty) {
        out.append('[');
        Iterator<?> iterator = values.iterator();
        if (!iterator.hasNext()) {
            out.append(']');
            return;
        }
        if (pretty) {
            out.append('\n');
        }
        while (iterator.hasNext()) {
            if (pretty) {
                indent(out, indent + 1);
            }
            write(out, iterator.next(), indent + 1, pretty);
            if (iterator.hasNext()) {
                out.append(',');
            }
            if (pretty) {
                out.append('\n');
            }
        }
        if (pretty) {
            indent(out, indent);
        }
        out.append(']');
    }

    private static void indent(StringBuilder out, int level) {
        out.append("  ".repeat(Math.max(0, level)));
    }

    private static void quote(StringBuilder out, String value) {
        out.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }
}
