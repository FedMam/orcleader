package org.graphtreeheap.orcleader.report;

import org.graphtreeheap.orcleader.metadata.ColumnMetadata;
import org.graphtreeheap.orcleader.metadata.FileMetadata;
import org.graphtreeheap.orcleader.profile.ColumnProfile;
import org.graphtreeheap.orcleader.profile.CrossColumnStats;
import org.graphtreeheap.orcleader.profile.DeltaFrequency;
import org.graphtreeheap.orcleader.profile.NumericStats;
import org.graphtreeheap.orcleader.profile.SortednessStats;
import org.graphtreeheap.orcleader.profile.StringStats;
import org.graphtreeheap.orcleader.profile.TableProfile;
import org.graphtreeheap.orcleader.profile.ValueFrequency;
import org.graphtreeheap.orcleader.table.ColumnType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Renders a {@link TableProfile} as a text table and a JSON document. */
public final class ProfileOutput {

    private ProfileOutput() {
    }

    public record Artifacts(Path json, Path text) {
    }

    public static Artifacts write(TableProfile profile, Path outputDir) throws IOException {
        Files.createDirectories(outputDir);
        String base = baseName(profile.metadata().path());
        Path json = outputDir.resolve(base + ".json");
        Path text = outputDir.resolve(base + ".txt");
        writeJson(profile, json);
        Files.writeString(text, renderText(profile), StandardCharsets.UTF_8);
        return new Artifacts(json, text);
    }

    public static void writeJson(TableProfile profile, Path file) throws IOException {
        Files.createDirectories(file.toAbsolutePath().getParent());
        Files.writeString(file, Json.pretty(toMap(profile)), StandardCharsets.UTF_8);
    }

    public static String renderText(TableProfile profile) {
        FileMetadata file = profile.metadata();
        StringBuilder out = new StringBuilder();
        out.append("Column profile\n");
        out.append("==============\n");
        out.append("file: ").append(file.path()).append('\n');
        out.append("format: ").append(file.format())
                .append("  size: ").append(bytes(file.fileBytes()))
                .append("  rows: ").append(count(file.rowCount()))
                .append(file.rowCountExact() ? "" : " (sampled)")
                .append("  row groups/stripes: ").append(file.rowGroups())
                .append("  compression: ").append(blank(file.compression(), "-"))
                .append('\n');
        if (!file.createdBy().isBlank() || !file.writerVersion().isBlank()) {
            out.append("writer: ").append(blank(file.createdBy(), "-"));
            if (!file.writerVersion().isBlank()) {
                out.append(" (").append(file.writerVersion()).append(')');
            }
            out.append('\n');
        }
        out.append("sample: ").append(count(profile.sampledRows())).append(" rows");
        if (profile.sourceRows() > 0) {
            out.append(" from ").append(count(profile.sourceRows())).append(" source rows");
        }
        out.append("; ").append(profile.columns().size()).append(" columns profiled");
        int metadataOnly = file.columns().size() - profile.columns().size();
        if (metadataOnly > 0) {
            out.append(", ").append(metadataOnly).append(" metadata-only");
        }
        out.append("\n\n");

        out.append("Statistics scope: sample; ordering only within independent windows.\n");
        if (!profile.fullScan().isEmpty()) {
            out.append("Full-source cardinality and dictionary growth:\n")
                    .append(Json.pretty(profile.fullScan())).append('\n');
        }
        out.append("Column statistics\n");
        out.append("-----------------\n");
        out.append(String.format(Locale.ROOT,
                "%-22s %-14s %8s %10s %14s %14s %-20s %6s %6s %6s %-15s %6s %7s %-10s%n",
                "column", "type", "nulls", "distinct", "min", "max", "top value",
                "top1%", "H", "dH", "order", "inc%", "avgRun", "shape"));
        for (ColumnProfile column : profile.columns()) {
            SortednessStats sortedness = column.sortedness();
            NumericStats numeric = column.numericStats();
            String top = column.topValues().isEmpty() ? "-" : column.topValues().get(0).value();
            out.append(String.format(Locale.ROOT,
                    "%-22s %-14s %8s %10s %14s %14s %-20s %6s %6s %6s %-15s %6s %7s %-10s%n",
                    col(column.name(), 22),
                    col(column.type().toString(), 14),
                    percent(column.nullRatio()),
                    distinct(column),
                    col(blank(column.min(), "-"), 14),
                    col(blank(column.max(), "-"), 14),
                    col(top, 20),
                    percent(column.top1Share()),
                    number(column.valueEntropyBits()),
                    numeric == null || numeric.deltaEntropyBits() == null
                            ? "-" : number(numeric.deltaEntropyBits()),
                    col(sortedness.order().name(), 15),
                    percent(sortedness.increasingRatio()),
                    String.format(Locale.ROOT, "%.2f", column.runLengths().averageRunLength()),
                    shape(column)));
            if (!"ok".equals(column.status()) && !"all-null".equals(column.status())) {
                out.append("  status: ").append(column.status()).append('\n');
            }
        }

        if (!file.columns().isEmpty()) {
            out.append('\n');
            out.append("Footer metadata\n");
            out.append("---------------\n");
            out.append(String.format(Locale.ROOT,
                    "%-22s %-12s %-20s %8s %5s %8s %-30s %-10s %12s %-14s %-14s%n",
                    "column", "physical", "logical", "nullable", "depth", "def/rep",
                    "encodings", "codec", "compressed", "stats min", "stats max"));
            for (ColumnMetadata column : file.columns()) {
                out.append(String.format(Locale.ROOT,
                        "%-22s %-12s %-20s %8s %5d %8s %-30s %-10s %12s %-14s %-14s%n",
                        col(column.path(), 22),
                        col(column.physicalType(), 12),
                        col(blank(column.logicalType(), "-"), 20),
                        column.nullable() ? "yes" : "no",
                        column.nestingDepth(),
                        levels(column),
                        col(blank(column.encodings(), "-"), 30),
                        col(blank(column.codec(), "-"), 10),
                        column.compressedBytes() < 0 ? "-" : count(column.compressedBytes()),
                        col(blank(column.statisticsMin(), "-"), 14),
                        col(blank(column.statisticsMax(), "-"), 14)));
            }
        }

        CrossColumnStats cross = profile.crossColumn();
        out.append('\n');
        out.append("Cross-column hints\n");
        out.append("-------------------\n");
        out.append("candidate sort keys: ").append(cross.candidateSortKeys().isEmpty()
                ? "none detected" : String.join(", ", cross.candidateSortKeys())).append('\n');
        if (cross.sharedDictionaries().isEmpty()) {
            out.append("shared dictionaries: none detected\n");
        } else {
            out.append("shared dictionaries:\n");
            for (CrossColumnStats.SharedDictionary dictionary : cross.sharedDictionaries()) {
                out.append(String.format(Locale.ROOT,
                        "  %s / %s  jaccard=%.2f (%d/%d values)%n",
                        dictionary.columnA(), dictionary.columnB(), dictionary.jaccard(),
                        dictionary.sharedValues(), dictionary.unionValues()));
            }
        }
        if (cross.functionalDependencies().isEmpty()) {
            out.append("functional dependencies: none detected\n");
        } else {
            out.append("functional dependencies:\n");
            for (CrossColumnStats.FunctionalDependency dependency : cross.functionalDependencies()) {
                out.append(String.format(Locale.ROOT, "  %s -> %s  (checked %d rows)%n",
                        dependency.determinant(), dependency.dependent(), dependency.checkedRows()));
            }
        }
        return out.toString();
    }

    public static Map<String, Object> toMap(TableProfile profile) {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("schemaVersion", 2);
        root.put("environment", org.graphtreeheap.orcleader.runtime.RunMetadata.environment());
        root.put("file", fileMap(profile.metadata()));
        root.put("fullScan", profile.fullScan());
        root.put("scopes", Map.of("columns", "sample", "crossColumn", "sample-heuristic",
                "file", profile.metadata().rowCountExact() ? "source-footer" : "csv-sample-inference",
                "fullScan", "full-source-stream", "ordering", "within-sample-windows-only"));
        Map<String, Object> sample = new LinkedHashMap<>();
        sample.put("rows", profile.sampledRows());
        sample.put("sourceRows", profile.sourceRows());
        sample.put("windowStarts", profile.windowStarts());
        sample.put("windows", profile.sampleWindows().stream().map(w -> w.toMap()).toList());
        sample.put("algorithm", "contiguous-windows-v1");
        sample.put("csvBoundaryRule", "skip first line when byte start > 0; drop truncated final line");
        List<String> profiled = profile.columns().stream().map(ColumnProfile::name).toList();
        root.put("metadataOnly", profile.metadata().columns().stream()
                .filter(c -> !profiled.contains(c.path()))
                .map(c -> Map.of("path", c.path(), "reason", "unsupported flat value type or nested/repeated field"))
                .toList());
        root.put("sample", sample);

        List<Object> columns = new ArrayList<>(profile.columns().size());
        for (ColumnProfile column : profile.columns()) {
            columns.add(columnMap(column, profile.metadata().column(column.name())));
        }
        root.put("columns", columns);
        root.put("crossColumn", crossColumnMap(profile.crossColumn()));
        return root;
    }

    private static Map<String, Object> fileMap(FileMetadata file) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("path", file.path().toString());
        map.put("format", file.format());
        map.put("sizeBytes", file.fileBytes());
        map.put("rows", file.rowCount());
        map.put("rowCountExact", file.rowCountExact());
        map.put("rowGroups", file.rowGroups());
        map.put("compression", file.compression());
        map.put("createdBy", file.createdBy());
        map.put("writerVersion", file.writerVersion());
        map.put("properties", file.properties());
        List<Object> columns = new ArrayList<>(file.columns().size());
        for (ColumnMetadata column : file.columns()) {
            columns.add(columnMetadataMap(column));
        }
        map.put("columns", columns);
        return map;
    }

    private static Map<String, Object> columnMetadataMap(ColumnMetadata column) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("name", column.name());
        map.put("path", column.path());
        map.put("physicalType", column.physicalType());
        map.put("logicalType", column.logicalType());
        map.put("nullable", column.nullable());
        map.put("repeated", column.repeated());
        map.put("nestingDepth", column.nestingDepth());
        map.put("maxDefinitionLevel", column.maxDefinitionLevel());
        map.put("maxRepetitionLevel", column.maxRepetitionLevel());
        map.put("valueCount", column.valueCount());
        map.put("compressedBytes", column.compressedBytes());
        map.put("uncompressedBytes", column.uncompressedBytes());
        map.put("encodings", column.encodings());
        map.put("codec", column.codec());
        map.put("hasDictionary", column.hasDictionary());
        Map<String, Object> statistics = new LinkedHashMap<>();
        statistics.put("min", column.statisticsMin());
        statistics.put("max", column.statisticsMax());
        statistics.put("nullCount", column.statisticsNullCount());
        statistics.put("distinctCount", column.statisticsDistinctCount());
        map.put("statistics", statistics);
        return map;
    }

    private static Map<String, Object> columnMap(ColumnProfile column, ColumnMetadata metadata) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("name", column.name());
        map.put("type", column.type().toString());
        map.put("rows", column.rows());
        map.put("nonNull", column.nonNullCount());
        map.put("nulls", column.nullCount());
        map.put("nullRatio", column.nullRatio());
        map.put("distinct", column.distinctCount());
        map.put("distinctExact", column.distinctExact());
        map.put("distinctRatio", column.distinctRatio());
        map.put("min", column.min());
        map.put("max", column.max());
        List<Object> topValues = new ArrayList<>(column.topValues().size());
        for (ValueFrequency value : column.topValues()) {
            Map<String, Object> valueMap = new LinkedHashMap<>();
            valueMap.put("value", value.value());
            valueMap.put("count", value.count());
            valueMap.put("share", value.share());
            topValues.add(valueMap);
        }
        map.put("topValues", topValues);
        map.put("top1Share", column.top1Share());
        map.put("entropyBits", column.valueEntropyBits());
        map.put("entropyExact", column.entropyExact());
        map.put("sortedness", sortednessMap(column.sortedness()));
        Map<String, Object> runs = new LinkedHashMap<>();
        runs.put("runs", column.runLengths().runs());
        runs.put("rows", column.runLengths().rows());
        runs.put("averageRunLength", column.runLengths().averageRunLength());
        runs.put("maxRunLength", column.runLengths().maxRunLength());
        map.put("runLengths", runs);
        map.put("stringShape", column.stringShape());
        map.put("stringStats", stringStatsMap(column.stringStats()));
        map.put("numericStats", numericStatsMap(column.numericStats()));
        map.put("status", column.status());
        map.put("metadata", metadata == null ? null : columnMetadataMap(metadata));
        return map;
    }

    private static Map<String, Object> sortednessMap(SortednessStats sortedness) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("order", sortedness.order());
        map.put("comparisons", sortedness.comparisons());
        map.put("increasing", sortedness.increasing());
        map.put("decreasing", sortedness.decreasing());
        map.put("equal", sortedness.equal());
        map.put("unordered", sortedness.unordered());
        map.put("increasingRatio", sortedness.increasingRatio());
        map.put("decreasingRatio", sortedness.decreasingRatio());
        map.put("equalRatio", sortedness.equalRatio());
        map.put("longestIncreasingRun", sortedness.longestIncreasingRun());
        map.put("longestNonDecreasingRun", sortedness.longestNonDecreasingRun());
        map.put("longestDecreasingRun", sortedness.longestDecreasingRun());
        map.put("longestNonIncreasingRun", sortedness.longestNonIncreasingRun());
        map.put("windowSize", sortedness.windowSize());
        map.put("windowComparisons", sortedness.windowComparisons());
        map.put("windowIncreasingRatio", sortedness.windowIncreasingRatio());
        map.put("locallySortedOnly", sortedness.locallySortedOnly());
        return map;
    }

    private static Map<String, Object> stringStatsMap(StringStats stats) {
        if (stats == null) {
            return null;
        }
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("minLength", stats.minLength());
        map.put("maxLength", stats.maxLength());
        map.put("avgLength", stats.avgLength());
        map.put("p50Length", stats.p50Length());
        map.put("p90Length", stats.p90Length());
        map.put("p99Length", stats.p99Length());
        map.put("lengthBuckets", stats.lengthBuckets());
        map.put("commonPrefixLength", stats.commonPrefixLength());
        map.put("avgAdjacentCommonPrefix", stats.avgAdjacentCommonPrefix());
        map.put("asciiRatio", stats.asciiRatio());
        map.put("uuidRatio", stats.uuidRatio());
        map.put("urlRatio", stats.urlRatio());
        map.put("jsonRatio", stats.jsonRatio());
        map.put("numericRatio", stats.numericRatio());
        map.put("idRatio", stats.idRatio());
        return map;
    }

    private static Map<String, Object> numericStatsMap(NumericStats stats) {
        if (stats == null) {
            return null;
        }
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("min", stats.min());
        map.put("max", stats.max());
        map.put("bitWidth", stats.bitWidth());
        map.put("negativeCount", stats.negativeCount());
        map.put("zeroCount", stats.zeroCount());
        map.put("nanCount", stats.nanCount());
        map.put("positiveInfinityCount", stats.positiveInfinityCount());
        map.put("negativeInfinityCount", stats.negativeInfinityCount());
        map.put("negativeZeroCount", stats.negativeZeroCount());
        map.put("deltaCount", stats.deltaCount());
        map.put("deltaMin", stats.deltaMin());
        map.put("deltaMax", stats.deltaMax());
        map.put("deltaMeanAbs", stats.deltaMeanAbs());
        map.put("deltaPositiveRatio", stats.deltaPositiveRatio());
        map.put("deltaNegativeRatio", stats.deltaNegativeRatio());
        map.put("deltaZeroRatio", stats.deltaZeroRatio());
        map.put("deltaEntropyBits", stats.deltaEntropyBits());
        map.put("deltaEntropyExact", stats.deltaEntropyExact());
        List<Object> topDeltas = new ArrayList<>(stats.topDeltas().size());
        for (DeltaFrequency delta : stats.topDeltas()) {
            Map<String, Object> deltaMap = new LinkedHashMap<>();
            deltaMap.put("value", delta.value());
            deltaMap.put("count", delta.count());
            deltaMap.put("share", delta.share());
            topDeltas.add(deltaMap);
        }
        map.put("topDeltas", topDeltas);
        return map;
    }

    private static Map<String, Object> crossColumnMap(CrossColumnStats cross) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("candidateSortKeys", cross.candidateSortKeys());
        List<Object> dictionaries = new ArrayList<>(cross.sharedDictionaries().size());
        for (CrossColumnStats.SharedDictionary dictionary : cross.sharedDictionaries()) {
            Map<String, Object> value = new LinkedHashMap<>();
            value.put("columnA", dictionary.columnA());
            value.put("columnB", dictionary.columnB());
            value.put("sharedValues", dictionary.sharedValues());
            value.put("unionValues", dictionary.unionValues());
            value.put("jaccard", dictionary.jaccard());
            dictionaries.add(value);
        }
        map.put("sharedDictionaries", dictionaries);
        List<Object> dependencies = new ArrayList<>(cross.functionalDependencies().size());
        for (CrossColumnStats.FunctionalDependency dependency : cross.functionalDependencies()) {
            Map<String, Object> value = new LinkedHashMap<>();
            value.put("determinant", dependency.determinant());
            value.put("dependent", dependency.dependent());
            value.put("checkedRows", dependency.checkedRows());
            dependencies.add(value);
        }
        map.put("functionalDependencies", dependencies);
        return map;
    }

    private static String baseName(Path path) {
        String name = path.getFileName().toString();
        String source = path.toAbsolutePath().normalize().toString();
        return name.substring(0, Math.min(name.length(), 150)) + "-"
                + java.util.UUID.nameUUIDFromBytes(source.getBytes(StandardCharsets.UTF_8));
    }

    private static String distinct(ColumnProfile column) {
        String prefix = column.distinctExact() ? "" : "~";
        return prefix + String.format(Locale.ROOT, "%,d", column.distinctCount());
    }

    private static String shape(ColumnProfile column) {
        if (column.stringShape() != null) {
            return column.stringShape().name();
        }
        if (column.type().kind() == ColumnType.Kind.DATE) {
            return "DATE";
        }
        if (column.type().isTimestamp()) {
            return "TIMESTAMP";
        }
        if (column.numericStats() != null) {
            return "NUMERIC";
        }
        return "-";
    }

    private static String levels(ColumnMetadata column) {
        if (column.maxDefinitionLevel() < 0 || column.maxRepetitionLevel() < 0) {
            return "-/-";
        }
        return column.maxDefinitionLevel() + "/" + column.maxRepetitionLevel();
    }

    private static String percent(double value) {
        return String.format(Locale.ROOT, "%.1f%%", value * 100.0);
    }

    private static String number(double value) {
        return String.format(Locale.ROOT, "%.2f", value);
    }

    private static String count(long value) {
        return String.format(Locale.ROOT, "%,d", value);
    }

    private static String bytes(long value) {
        if (value < 0) {
            return "-";
        }
        double size = value;
        String[] units = {"B", "KB", "MB", "GB", "TB"};
        int unit = 0;
        while (size >= 1024.0 && unit < units.length - 1) {
            size /= 1024.0;
            unit++;
        }
        if (unit == 0) {
            return String.format(Locale.ROOT, "%d B", value);
        }
        return String.format(Locale.ROOT, "%.1f %s", size, units[unit]);
    }

    private static String blank(String value, String fallback) {
        return value == null || value.isBlank() ? fallback : value;
    }

    private static String col(String value, int width) {
        String text = value == null ? "" : value;
        if (text.length() > width) {
            text = text.substring(0, Math.max(0, width - 3)) + "...";
        }
        return text;
    }
}
