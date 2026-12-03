package org.graphtreeheap.orcleader.bench;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Writes the matrix in three shapes: machine-readable CSV, JSON, and a
 * human-readable summary of the per-column winners.
 */
public final class MatrixOutput {

    private MatrixOutput() {
    }

    public static Path write(List<MatrixRow> rows, Path outputDir) throws IOException {
        Files.createDirectories(outputDir);
        Path csv = outputDir.resolve("matrix.csv");
        Path json = outputDir.resolve("matrix.json");
        Path summaryFile = outputDir.resolve("summary.txt");
        writeCsv(rows, csv);
        writeJson(rows, json);
        String summary = summary(rows);
        Files.writeString(summaryFile, summary, StandardCharsets.UTF_8);
        return csv.getParent();
    }

    public static void writeCsv(List<MatrixRow> rows, Path file) throws IOException {
        try (BufferedWriter writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
            writer.write("corpus,column,column_type,format,encoding,codec,level,rows,source_rows,"
                    + "file_bytes,encoded_bytes,compressed_bytes,write_nanos,read_nanos,"
                    + "verified,actual_encodings,status\n");
            for (MatrixRow row : rows) {
                writer.write(String.join(",",
                        escape(row.corpus()), escape(row.column()), escape(row.columnType()),
                        row.format(), row.encoding(), escape(row.codec()),
                        Integer.toString(row.level()), Long.toString(row.rows()),
                        Long.toString(row.sourceRows()), Long.toString(row.fileBytes()),
                        Long.toString(row.encodedBytes()), Long.toString(row.compressedBytes()),
                        Long.toString(row.writeNanos()), Long.toString(row.readNanos()),
                        Boolean.toString(row.verified()), escape(row.actualEncodings()),
                        escape(row.status())));
                writer.write('\n');
            }
        }
    }

    public static void writeJson(List<MatrixRow> rows, Path file) throws IOException {
        StringBuilder json = new StringBuilder();
        json.append("[\n");
        for (int i = 0; i < rows.size(); i++) {
            MatrixRow row = rows.get(i);
            json.append("  {\"corpus\":").append(quote(row.corpus()))
                    .append(",\"column\":").append(quote(row.column()))
                    .append(",\"columnType\":").append(quote(row.columnType()))
                    .append(",\"format\":").append(quote(row.format()))
                    .append(",\"encoding\":").append(quote(row.encoding()))
                    .append(",\"codec\":").append(quote(row.codec()))
                    .append(",\"level\":").append(row.level())
                    .append(",\"rows\":").append(row.rows())
                    .append(",\"sourceRows\":").append(row.sourceRows())
                    .append(",\"fileBytes\":").append(row.fileBytes())
                    .append(",\"encodedBytes\":").append(row.encodedBytes())
                    .append(",\"compressedBytes\":").append(row.compressedBytes())
                    .append(",\"writeNanos\":").append(row.writeNanos())
                    .append(",\"readNanos\":").append(row.readNanos())
                    .append(",\"verified\":").append(row.verified())
                    .append(",\"actualEncodings\":").append(quote(row.actualEncodings()))
                    .append(",\"status\":").append(quote(row.status()))
                    .append('}');
            if (i + 1 < rows.size()) {
                json.append(',');
            }
            json.append('\n');
        }
        json.append("]\n");
        Files.writeString(file, json.toString(), StandardCharsets.UTF_8);
    }

    public static String summary(List<MatrixRow> rows) {
        StringBuilder out = new StringBuilder();
        out.append("Ground-truth matrix\n");
        out.append("===================\n");
        long ok = rows.stream().filter(MatrixRow::ok).count();
        long failed = rows.size() - ok;
        out.append(String.format(Locale.ROOT, "%d measurements, %d ok, %d failed%n%n", rows.size(), ok, failed));

        Map<String, List<MatrixRow>> byCorpusAndFormat = new LinkedHashMap<>();
        for (MatrixRow row : rows) {
            byCorpusAndFormat.computeIfAbsent(row.corpus() + "\u0000" + row.format(),
                    key -> new ArrayList<>()).add(row);
        }

        for (Map.Entry<String, List<MatrixRow>> entry : byCorpusAndFormat.entrySet()) {
            String[] key = entry.getKey().split("\u0000", 2);
            List<MatrixRow> group = entry.getValue();
            out.append(key[0]).append("  [").append(key[1]).append("]\n");
            out.append(String.format(Locale.ROOT, "  %-24s %-22s %-14s %12s %12s %9s %9s%n",
                    "column", "best encoding", "codec", "file bytes", "encoded", "write ms", "read ms"));

            Map<String, MatrixRow> bestByColumn = new LinkedHashMap<>();
            for (MatrixRow row : group) {
                if (!row.ok()) {
                    continue;
                }
                bestByColumn.merge(row.column(), row,
                        (a, b) -> a.fileBytes() <= b.fileBytes() ? a : b);
            }
            long bestTotal = 0;
            long plainTotal = 0;
            boolean plainComplete = !bestByColumn.isEmpty();
            for (Map.Entry<String, MatrixRow> best : bestByColumn.entrySet()) {
                MatrixRow row = best.getValue();
                bestTotal += row.fileBytes();
                out.append(String.format(Locale.ROOT, "  %-24s %-22s %-14s %12d %12d %9.2f %9.2f%n",
                        row.column(), row.encoding(), row.candidateLabel(), row.fileBytes(),
                        row.encodedBytes(), row.writeMillis(), row.readMillis()));
                MatrixRow plain = group.stream()
                        .filter(r -> r.ok() && r.column().equals(best.getKey())
                                && "PLAIN".equals(r.encoding())
                                && ("UNCOMPRESSED".equals(r.codec()) || "NONE".equals(r.codec())))
                        .findFirst().orElse(null);
                if (plain == null) {
                    plainComplete = false;
                } else {
                    plainTotal += plain.fileBytes();
                }
            }
            out.append(String.format(Locale.ROOT,
                    "  oracle total: %,d bytes per row-set across %d columns%n",
                    bestTotal, bestByColumn.size()));
            if (plainComplete && plainTotal > 0) {
                double saving = 100.0 * (plainTotal - bestTotal) / plainTotal;
                out.append(String.format(Locale.ROOT,
                        "  PLAIN+UNCOMPRESSED total: %,d bytes; best saves %.1f%%%n",
                        plainTotal, saving));
            }
            List<MatrixRow> failures = group.stream().filter(r -> !r.ok()).toList();
            if (!failures.isEmpty()) {
                out.append("  failed candidates:\n");
                Set<String> unique = new LinkedHashSet<>();
                for (MatrixRow failure : failures) {
                    String line = "    " + failure.column() + " " + failure.encoding()
                            + "/" + failure.codec() + ": " + failure.status();
                    if (unique.add(line)) {
                        out.append(line).append('\n');
                    }
                }
            }
            out.append('\n');
        }

        if (failed > 0) {
            out.append(String.format(Locale.ROOT,
                    "%d candidates failed; see matrix.csv status column for details.%n", failed));
        }
        return out.toString();
    }

    private static String escape(String value) {
        if (value == null) {
            return "";
        }
        if (value.indexOf(',') < 0 && value.indexOf('"') < 0 && value.indexOf('\n') < 0) {
            return value;
        }
        return '"' + value.replace("\"", "\"\"") + '"';
    }

    private static String quote(String value) {
        Objects.requireNonNull(value, "value");
        StringBuilder out = new StringBuilder("\"");
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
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
        return out.append('"').toString();
    }

    static List<MatrixRow> sortedByColumnAndSize(List<MatrixRow> rows) {
        List<MatrixRow> copy = new ArrayList<>(rows);
        copy.sort(Comparator.comparing(MatrixRow::column)
                .thenComparingLong(MatrixRow::fileBytes));
        return copy;
    }
}
