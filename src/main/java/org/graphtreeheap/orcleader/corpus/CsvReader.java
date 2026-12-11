package org.graphtreeheap.orcleader.corpus;

import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.ColumnType;
import org.graphtreeheap.orcleader.table.Table;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Reads delimited text (CSV, TPC-H {@code .tbl}, TPC-DS {@code .dat}) into a
 * sampled {@link Table}.
 *
 * <p>Two passes are made over the same contiguous windows. The first infers a
 * type per column; the second fills primitive arrays. Types are inferred only
 * from the sample, which is exactly the data the matrix measures, so the
 * inference can never disagree with the writer.
 *
 * <p>The parser understands double-quoted fields and doubled quotes inside
 * them. It does not support embedded line breaks in quoted fields; TPC and NYC
 * Taxi data do not contain them.
 */
public final class CsvReader {

    private static final int READ_BUFFER = 64 * 1024;
    private static final Pattern INTEGER = Pattern.compile("[+-]?\\d+");
    private static final Pattern DECIMAL = Pattern.compile("[+-]?(\\d+(\\.\\d*)?|\\.\\d+)([eE][+-]?\\d+)?");
    private static final Pattern DATE_TOKEN = Pattern.compile("\\d{4}-\\d{2}-\\d{2}");
    private static final Pattern TIMESTAMP_TOKEN =
            Pattern.compile("\\d{4}-\\d{2}-\\d{2}[ T]\\d{2}:\\d{2}:\\d{2}(\\.\\d{1,9})?");

    private static final int MAX_BATCH_ROWS = 1024;
    private static final long MAX_BATCH_BYTES = 4L * 1024 * 1024;
    private static final int MAX_LINE_CHARS = 1024 * 1024;

    /** Full-pass cardinality uses decoded tokens, without sample-dependent type inference. */
    public static void scanFull(Path path, CsvOptions options, List<String> selected, TableConsumer sink)
            throws IOException {
        scanFull(path, options, selected, ScanLimits.unbounded(), sink);
    }

    public static void scanFull(Path path, CsvOptions options, List<String> selected,
                                ScanLimits limits, TableConsumer sink) throws IOException {
        try (BufferedReader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            List<String> names = new ArrayList<>();
            if (options.header()) {
                String header = readFullLine(reader);
                if (header != null) for (String name : split(header, options)) {
                    names.add(uniqueName(names, name));
                }
            }
            TokenBatch batch = names.isEmpty() ? null : new TokenBatch(names, selected, limits);
            String line;
            while ((line = readFullLine(reader)) != null) {
                if (line.isEmpty()) continue;
                List<String> fields = split(line, options);
                if (batch == null) {
                    for (int i = 0; i < fields.size(); i++) names.add("c" + i);
                    batch = new TokenBatch(names, selected, limits);
                }
                batch.add(fields, options, sink);
            }
            if (batch != null) batch.emit(sink);
        }
    }

    /** BufferedReader.readLine has no size limit; reject oversized records before allocating them. */
    private static String readFullLine(BufferedReader reader) throws IOException {
        StringBuilder line = new StringBuilder();
        int c;
        while ((c = reader.read()) != -1) {
            if (c == '\n') return line.toString();
            if (c == '\r') {
                reader.mark(1);
                if (reader.read() != '\n') reader.reset();
                return line.toString();
            }
            if (line.length() == MAX_LINE_CHARS) {
                throw new IOException("CSV full scan line exceeds " + MAX_LINE_CHARS + " character decoder limit");
            }
            line.append((char) c);
        }
        return line.isEmpty() ? null : line.toString();
    }

    private static final class TokenBatch {
        private final List<String> names = new ArrayList<>();
        private final List<Integer> indexes = new ArrayList<>();
        private final List<List<byte[]>> values = new ArrayList<>();
        private final int sourceColumns;
        private final ScanLimits.Budget budget;
        private int rows;
        private long payload;

        TokenBatch(List<String> sourceNames, List<String> selected, ScanLimits limits) throws IOException {
            sourceColumns = sourceNames.size();
            for (int i = 0; i < sourceColumns; i++) {
                if (!selected.isEmpty() && !selected.contains(sourceNames.get(i))) continue;
                names.add(sourceNames.get(i));
                indexes.add(i);
                values.add(new ArrayList<>());
            }
            if (names.isEmpty()) throw new IOException("no selected CSV columns");
            budget = limits.budget();
        }

        void add(List<String> fields, CsvOptions options, TableConsumer sink) throws IOException {
            if (fields.size() != sourceColumns) throw new IOException("CSV full scan: inconsistent field count");
            byte[][] row = new byte[names.size()][];
            long rowPayload = 16L * names.size();
            for (int i = 0; i < names.size(); i++) {
                String token = fields.get(indexes.get(i));
                if (!isNull(token, options)) {
                    row[i] = token.getBytes(StandardCharsets.UTF_8);
                    rowPayload += 24L + row[i].length;
                }
            }
            budget.add(1, rowPayload, names.size());
            if (rowPayload > MAX_BATCH_BYTES) throw new IOException("CSV row exceeds decoded batch byte limit");
            if (rows > 0 && (rows == MAX_BATCH_ROWS || rowPayload > MAX_BATCH_BYTES - payload)) emit(sink);
            for (int i = 0; i < row.length; i++) values.get(i).add(row[i]);
            rows++;
            payload += rowPayload;
        }

        void emit(TableConsumer sink) throws IOException {
            if (rows == 0) return;
            List<Column> columns = new ArrayList<>();
            for (int i = 0; i < names.size(); i++) {
                byte[][] bytes = values.get(i).toArray(byte[][]::new);
                BitSet nulls = new BitSet();
                for (int row = 0; row < bytes.length; row++) if (bytes[row] == null) nulls.set(row);
                columns.add(Column.binaries(names.get(i), ColumnType.string(), bytes, nulls));
            }
            sink.accept(Table.of(columns));
            values.forEach(List::clear);
            rows = 0;
            payload = 0;
        }
    }

    private CsvReader() {
    }

    public static Table read(Path path, CsvOptions options, SampleSpec sample) throws IOException {
        Objects.requireNonNull(path, "path");
        long length = Files.size(path);
        if (length == 0) {
            throw new IOException("empty file: " + path);
        }
        // Very small files do not benefit from windows and byte-range windows
        // would overlap them; fall back to a single window.
        int windows = Math.min(sample.windows(), Math.max(1, (int) (length / 4096)));

        List<String> header = options.header() ? readHeader(path, options) : List.of();

        List<Kind> kinds = new ArrayList<>();
        BitSet integersNotExactlyDouble = new BitSet();
        long[] rowCount = {0};
        scan(path, options, sample, windows, (fields, ignored) -> {
            while (kinds.size() < fields.size()) {
                kinds.add(null);
            }
            for (int i = 0; i < fields.size(); i++) {
                String token = fields.get(i);
                if (isNull(token, options)) {
                    continue;
                }
                Kind kind = classify(token);
                if (kind == Kind.INT64) {
                    long value = Long.parseLong(token);
                    if (!new java.math.BigDecimal((double) value).toBigIntegerExact()
                            .equals(java.math.BigInteger.valueOf(value))) {
                        integersNotExactlyDouble.set(i);
                    }
                }
                kinds.set(i, merge(kinds.get(i), kind));
            }
            rowCount[0]++;
        });

        if (rowCount[0] == 0) {
            throw new IOException("no data rows found in " + path);
        }
        int rows = Math.toIntExact(rowCount[0]);
        int columnCount = kinds.size();
        for (int i = integersNotExactlyDouble.nextSetBit(0); i >= 0;
             i = integersNotExactlyDouble.nextSetBit(i + 1)) {
            if (kinds.get(i) == Kind.DOUBLE) {
                kinds.set(i, Kind.STRING);
            }
        }

        List<String> names = new ArrayList<>(columnCount);
        for (int i = 0; i < columnCount; i++) {
            String name = i < header.size() ? header.get(i) : "c" + i;
            names.add(uniqueName(names, name));
        }

        return buildColumns(path, options, sample, windows, rows, names, kinds);
    }

    private static Table buildColumns(Path path, CsvOptions options, SampleSpec sample, int windows,
                                      int rows, List<String> names, List<Kind> kinds) throws IOException {
        int columnCount = kinds.size();
        int[][] ints = new int[columnCount][];
        long[][] longs = new long[columnCount][];
        double[][] doubles = new double[columnCount][];
        boolean[][] booleans = new boolean[columnCount][];
        byte[][][] binaries = new byte[columnCount][][];
        BitSet[] nulls = new BitSet[columnCount];
        for (int i = 0; i < columnCount; i++) {
            nulls[i] = new BitSet(rows);
            Kind kind = kinds.get(i) == null ? Kind.STRING : kinds.get(i);
            switch (kind) {
                case BOOLEAN -> booleans[i] = new boolean[rows];
                case INT32, DATE -> ints[i] = new int[rows];
                case INT64, TIMESTAMP_MILLIS -> longs[i] = new long[rows];
                case DOUBLE -> doubles[i] = new double[rows];
                case STRING -> binaries[i] = new byte[rows][];
            }
        }

        int[] row = {0};
        int[] previousWindow = {-1};
        List<Integer> windowStarts = new ArrayList<>();
        List<Long> windowBytes = new ArrayList<>();
        List<Integer> windowIds = new ArrayList<>();
        long sourceBytes = Files.size(path);
        scan(path, options, sample, windows, (fields, window) -> {
            int r = row[0]++;
            if (window != previousWindow[0]) {
                windowStarts.add(r);
                windowBytes.add(sourceBytes * window / windows);
                windowIds.add(window);
                previousWindow[0] = window;
            }
            if (r >= rows) {
                throw new IOException("file changed between passes: " + path);
            }
            for (int i = 0; i < columnCount; i++) {
                String token = i < fields.size() ? fields.get(i) : null;
                if (isNull(token, options)) {
                    nulls[i].set(r);
                    continue;
                }
                Kind kind = kinds.get(i) == null ? Kind.STRING : kinds.get(i);
                try {
                    switch (kind) {
                        case BOOLEAN -> booleans[i][r] = Boolean.parseBoolean(token);
                        case INT32 -> ints[i][r] = Integer.parseInt(token);
                        case DATE -> ints[i][r] = (int) LocalDate.parse(token).toEpochDay();
                        case INT64 -> longs[i][r] = Long.parseLong(token);
                        case TIMESTAMP_MILLIS -> longs[i][r] = parseTimestampMillis(token);
                        case DOUBLE -> doubles[i][r] = Double.parseDouble(token);
                        case STRING -> binaries[i][r] = token.getBytes(StandardCharsets.UTF_8);
                    }
                } catch (NumberFormatException | DateTimeParseException e) {
                    throw new IOException("column " + names.get(i) + " value '" + token
                            + "' is not a " + kind, e);
                }
            }
        });

        if (row[0] != rows) {
            throw new IOException("file changed between passes: expected " + rows + " rows, got " + row[0]);
        }

        List<Column> columns = new ArrayList<>(columnCount);
        for (int i = 0; i < columnCount; i++) {
            Kind kind = kinds.get(i) == null ? Kind.STRING : kinds.get(i);
            Column column = switch (kind) {
                case BOOLEAN -> Column.booleans(names.get(i), ColumnType.booleanType(), booleans[i], nulls[i]);
                case INT32 -> Column.ints(names.get(i), ColumnType.int32(), ints[i], nulls[i]);
                case DATE -> Column.ints(names.get(i), ColumnType.date(), ints[i], nulls[i]);
                case INT64 -> Column.longs(names.get(i), ColumnType.int64(), longs[i], nulls[i]);
                case TIMESTAMP_MILLIS -> Column.longs(names.get(i), ColumnType.timestampMillis(),
                        longs[i], nulls[i]);
                case DOUBLE -> Column.doubles(names.get(i), ColumnType.doubleType(), doubles[i], nulls[i]);
                case STRING -> Column.binaries(names.get(i), ColumnType.string(), binaries[i], nulls[i]);
            };
            columns.add(column);
        }
        List<org.graphtreeheap.orcleader.table.SampleWindow> positions = new ArrayList<>();
        // window IDs need not be consecutive when an empty byte range yields no rows.
        for (int i = 0; i < windowStarts.size(); i++) {
            int end = i + 1 < windowStarts.size() ? windowStarts.get(i + 1) : rows;
            positions.add(new org.graphtreeheap.orcleader.table.SampleWindow(windowStarts.get(i),
                    end - windowStarts.get(i), -1, windowBytes.get(i), windowIds.get(i), "csv-byte-range"));
        }
        return Table.of(columns, -1, windowStarts).withSampleWindows(positions);
    }

    private static List<String> readHeader(Path path, CsvOptions options) throws IOException {
        try (InputStream in = Files.newInputStream(path);
             BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line = reader.readLine();
            if (line == null) {
                return List.of();
            }
            return split(stripCarriageReturn(line), options);
        }
    }

    /**
     * Streams the sampled rows. Each window is read independently from a byte
     * offset; the first (possibly partial) line of a window is dropped, and the
     * final line of every window except the last is dropped because the byte
     * limit may have cut it in half. This keeps windows contiguous without ever
     * mixing rows from different regions.
     */
    private static void scan(Path path, CsvOptions options, SampleSpec sample, int windows,
                             RowConsumer consumer) throws IOException {
        long length = Files.size(path);
        for (int w = 0; w < windows; w++) {
            int quota = sample.rowsPerWindow(w, windows);
            if (quota <= 0) {
                continue;
            }
            long start = length * w / windows;
            long end = length * (w + 1L) / windows;
            boolean lastWindow = w == windows - 1;
            try (InputStream raw = Files.newInputStream(path)) {
                raw.skipNBytes(start);
                LimitedInputStream limited = new LimitedInputStream(raw, end - start);
                BufferedReader reader = new BufferedReader(
                        new InputStreamReader(limited, StandardCharsets.UTF_8), READ_BUFFER);
                if (start > 0) {
                    reader.readLine();
                }
                if (w == 0 && options.header()) {
                    reader.readLine();
                }

                int taken = 0;
                String line;
                String pending = null;
                while (taken < quota && (line = reader.readLine()) != null) {
                    if (pending != null) {
                        accept(pending, options, w, consumer);
                        taken++;
                        if (taken >= quota) {
                            pending = null;
                            break;
                        }
                    }
                    pending = line;
                }
                if (pending != null && (lastWindow || !limited.limitReached())) {
                    accept(pending, options, w, consumer);
                }
            }
        }
    }

    private static void accept(String rawLine, CsvOptions options, int window, RowConsumer consumer)
            throws IOException {
        String line = stripCarriageReturn(rawLine);
        if (line.isEmpty()) {
            return;
        }
        consumer.accept(split(line, options), window);
    }

    private static List<String> split(String line, CsvOptions options) throws IOException {
        List<String> fields = new ArrayList<>();
        StringBuilder field = new StringBuilder();
        char delimiter = options.delimiter();
        boolean quoted = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (quoted) {
                if (c == '"') {
                    if (i + 1 < line.length() && line.charAt(i + 1) == '"') {
                        field.append('"');
                        i++;
                    } else {
                        quoted = false;
                    }
                } else {
                    field.append(c);
                }
            } else if (c == '"' && field.length() == 0) {
                quoted = true;
            } else if (c == delimiter) {
                fields.add(field.toString());
                field.setLength(0);
            } else {
                field.append(c);
            }
        }
        if (quoted) {
            throw new IOException("unclosed CSV quote: multiline fields are not supported");
        }
        fields.add(field.toString());
        if (options.dropTrailingDelimiter() && line.endsWith(String.valueOf(delimiter)) && !fields.isEmpty()) {
            fields.remove(fields.size() - 1);
        }
        return fields;
    }

    private static String stripCarriageReturn(String line) {
        return line.endsWith("\r") ? line.substring(0, line.length() - 1) : line;
    }

    private static boolean isNull(String token, CsvOptions options) {
        return token == null || (options.emptyAsNull() && token.isEmpty());
    }

    private static Kind classify(String token) {
        String lower = token.toLowerCase(Locale.ROOT);
        if (lower.equals("true") || lower.equals("false")) {
            return Kind.BOOLEAN;
        }
        if (INTEGER.matcher(token).matches()) {
            try {
                long value = Long.parseLong(token);
                return value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE ? Kind.INT32 : Kind.INT64;
            } catch (NumberFormatException e) {
                // Fits no machine integer; keep it as text rather than losing digits in a double.
                return Kind.STRING;
            }
        }
        if (DECIMAL.matcher(token).matches()) {
            return Kind.DOUBLE;
        }
        if (DATE_TOKEN.matcher(token).matches()) {
            try {
                LocalDate.parse(token);
                return Kind.DATE;
            } catch (DateTimeParseException e) {
                return Kind.STRING;
            }
        }
        if (TIMESTAMP_TOKEN.matcher(token).matches()) {
            try {
                parseTimestampMillis(token);
                return Kind.TIMESTAMP_MILLIS;
            } catch (DateTimeParseException e) {
                return Kind.STRING;
            }
        }
        return Kind.STRING;
    }

    /**
     * Parses a naive date or date-time as a UTC instant. CSV text carries no
     * zone, so treating the wall clock as UTC matches how Parquet and ORC
     * timestamps are exposed by the readers.
     */
    private static long parseTimestampMillis(String token) {
        if (DATE_TOKEN.matcher(token).matches()) {
            return LocalDate.parse(token).atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli();
        }
        LocalDateTime value = LocalDateTime.parse(token.replace(' ', 'T'));
        if (value.getNano() % 1_000_000 != 0) {
            // The sampled model has no nanosecond type; keep finer CSV values as text.
            throw new DateTimeParseException("timestamp exceeds millisecond precision", token, 0);
        }
        return value.toInstant(ZoneOffset.UTC).toEpochMilli();
    }

    private static Kind merge(Kind current, Kind next) {
        if (current == null || current == next) {
            return next;
        }
        if (current == Kind.STRING || next == Kind.STRING) {
            return Kind.STRING;
        }
        if (current == Kind.BOOLEAN || next == Kind.BOOLEAN) {
            return Kind.STRING;
        }
        boolean currentTemporal = current == Kind.DATE || current == Kind.TIMESTAMP_MILLIS;
        boolean nextTemporal = next == Kind.DATE || next == Kind.TIMESTAMP_MILLIS;
        if (currentTemporal || nextTemporal) {
            // A date and a timestamp can share a timestamp column; mixing a
            // temporal with a number or boolean cannot.
            return currentTemporal && nextTemporal ? Kind.TIMESTAMP_MILLIS : Kind.STRING;
        }
        if (current == Kind.DOUBLE || next == Kind.DOUBLE) {
            return Kind.DOUBLE;
        }
        return Kind.INT64;
    }

    private static String uniqueName(List<String> existing, String candidate) {
        String base = candidate.isEmpty() ? "c" + existing.size() : candidate;
        Set<String> seen = new HashSet<>(existing);
        if (!seen.contains(base)) {
            return base;
        }
        int suffix = 2;
        while (seen.contains(base + "_" + suffix)) {
            suffix++;
        }
        return base + "_" + suffix;
    }

    private enum Kind {
        BOOLEAN, INT32, DATE, INT64, TIMESTAMP_MILLIS, DOUBLE, STRING
    }

    @FunctionalInterface
    private interface RowConsumer {
        void accept(List<String> fields, int window) throws IOException;
    }
}
