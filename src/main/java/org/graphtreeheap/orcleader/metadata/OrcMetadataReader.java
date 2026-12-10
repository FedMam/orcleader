package org.graphtreeheap.orcleader.metadata;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.BinaryColumnStatistics;
import org.apache.orc.BooleanColumnStatistics;
import org.apache.orc.CollectionColumnStatistics;
import org.apache.orc.ColumnStatistics;
import org.apache.orc.DateColumnStatistics;
import org.apache.orc.DecimalColumnStatistics;
import org.apache.orc.DoubleColumnStatistics;
import org.apache.orc.IntegerColumnStatistics;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.orc.StringColumnStatistics;
import org.apache.orc.TimestampColumnStatistics;
import org.apache.orc.TypeDescription;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Reads ORC file, stripe and column statistics from the footer. */
final class OrcMetadataReader {

    private OrcMetadataReader() {
    }

    static FileMetadata read(Path path, List<String> selectedColumns) throws IOException {
        Configuration conf = new Configuration();
        org.apache.hadoop.fs.Path hadoopPath =
                new org.apache.hadoop.fs.Path(path.toAbsolutePath().toString());
        try (Reader reader = OrcFile.createReader(hadoopPath, OrcFile.readerOptions(conf))) {
            TypeDescription schema = reader.getSchema();
            ColumnStatistics[] statistics = reader.getStatistics();
            Set<String> wanted = selectedColumns == null || selectedColumns.isEmpty()
                    ? null : new LinkedHashSet<>(selectedColumns);

            List<ColumnMetadata> columns = new ArrayList<>();
            List<TypeDescription> children = schema.getChildren();
            List<String> names = schema.getFieldNames();
            if (children != null) {
                for (int i = 0; i < children.size(); i++) {
                    String name = names != null && i < names.size() ? names.get(i) : "c" + i;
                    collect(children.get(i), name, 0, false,
                            reader, statistics, wanted, columns);
                }
            }

            Map<String, String> properties = new LinkedHashMap<>();
            for (String key : reader.getMetadataKeys()) {
                ByteBuffer value = reader.getMetadataValue(key);
                if (value != null) {
                    properties.put(key, StandardCharsets.UTF_8.decode(value.duplicate()).toString());
                }
            }

            return new FileMetadata(
                    path,
                    "ORC",
                    Files.size(path),
                    reader.getNumberOfRows(),
                    true,
                    reader.getStripes().size(),
                    reader.getCompressionKind().name(),
                    reader.getSoftwareVersion(),
                    reader.getWriterVersion().name(),
                    properties,
                    columns);
        }
    }

    private static void collect(TypeDescription type, String path, int depth, boolean repeated,
                                Reader reader, ColumnStatistics[] statistics, Set<String> wanted,
                                List<ColumnMetadata> columns) {
        if (type.getCategory() == TypeDescription.Category.STRUCT
                || type.getCategory() == TypeDescription.Category.LIST
                || type.getCategory() == TypeDescription.Category.MAP
                || type.getCategory() == TypeDescription.Category.UNION) {
            List<TypeDescription> children = type.getChildren();
            if (children == null) {
                return;
            }
            boolean childRepeated = repeated
                    || type.getCategory() == TypeDescription.Category.LIST
                    || type.getCategory() == TypeDescription.Category.MAP
                    || type.getCategory() == TypeDescription.Category.UNION;
            for (int i = 0; i < children.size(); i++) {
                String childName = childName(type, i);
                collect(children.get(i), path + "." + childName, depth + 1,
                        childRepeated, reader, statistics, wanted, columns);
            }
            return;
        }

        String name = lastSegment(path);
        if (wanted != null && !wanted.contains(path) && !wanted.contains(name)) {
            return;
        }
        // TypeDescription does not expose the field name for a leaf without its
        // parent, so the last path segment is the stable display name.
        ColumnStatistics stat = type.getId() >= 0 && type.getId() < statistics.length
                ? statistics[type.getId()] : null;
        StatsPair pair = formatStatistics(stat);
        columns.add(new ColumnMetadata(
                name,
                path,
                type.getCategory().name(),
                logicalType(type),
                true,
                repeated,
                depth,
                -1,
                -1,
                stat == null ? 0 : stat.getNumberOfValues(),
                stat == null || stat.getBytesOnDisk() <= 0 ? -1 : stat.getBytesOnDisk(),
                -1,
                "ORC_ADAPTIVE",
                reader.getCompressionKind().name(),
                false,
                pair.min(),
                pair.max(),
                stat == null ? null : (stat.hasNull() ? null : 0L),
                null));
    }

    private static String childName(TypeDescription parent, int index) {
        List<String> names = parent.getFieldNames();
        if (names != null && index < names.size() && names.get(index) != null) {
            return names.get(index);
        }
        return switch (parent.getCategory()) {
            case LIST -> "item";
            case MAP -> index == 0 ? "key" : "value";
            default -> "field" + index;
        };
    }

    private static String lastSegment(String path) {
        int dot = path.lastIndexOf('.');
        return dot < 0 ? path : path.substring(dot + 1);
    }

    private static String logicalType(TypeDescription type) {
        return switch (type.getCategory()) {
            case DECIMAL -> "DECIMAL(" + type.getPrecision() + "," + type.getScale() + ")";
            case CHAR, VARCHAR -> type.getCategory().name() + "(" + type.getMaxLength() + ")";
            default -> type.getCategory().name();
        };
    }

    private static StatsPair formatStatistics(ColumnStatistics stat) {
        if (stat == null || stat.getNumberOfValues() == 0) {
            return new StatsPair(null, null);
        }
        if (stat instanceof IntegerColumnStatistics integers) {
            return new StatsPair(Long.toString(integers.getMinimum()),
                    Long.toString(integers.getMaximum()));
        }
        if (stat instanceof DoubleColumnStatistics doubles) {
            return new StatsPair(Double.toString(doubles.getMinimum()),
                    Double.toString(doubles.getMaximum()));
        }
        if (stat instanceof StringColumnStatistics strings) {
            return new StatsPair(strings.getMinimum(), strings.getMaximum());
        }
        if (stat instanceof BooleanColumnStatistics booleans) {
            return new StatsPair(booleans.getFalseCount() > 0 ? "false" : "true",
                    booleans.getTrueCount() > 0 ? "true" : "false");
        }
        if (stat instanceof DateColumnStatistics dates) {
            // getMinimumLocalDate() returns a Hive date whose toString is
            // "Hybrid AD ...", so format the epoch day directly instead.
            return new StatsPair(dates.getMinimumDayOfEpoch() == Long.MIN_VALUE
                    ? null : LocalDate.ofEpochDay(dates.getMinimumDayOfEpoch()).toString(),
                    dates.getMaximumDayOfEpoch() == Long.MAX_VALUE
                            ? null : LocalDate.ofEpochDay(dates.getMaximumDayOfEpoch()).toString());
        }
        if (stat instanceof DecimalColumnStatistics decimals) {
            return new StatsPair(decimals.getMinimum() == null
                    ? null : decimals.getMinimum().bigDecimalValue().toPlainString(),
                    decimals.getMaximum() == null
                            ? null : decimals.getMaximum().bigDecimalValue().toPlainString());
        }
        if (stat instanceof TimestampColumnStatistics timestamps) {
            java.sql.Timestamp min = timestamps.getMinimumUTC();
            java.sql.Timestamp max = timestamps.getMaximumUTC();
            return new StatsPair(min == null ? null : min.toInstant().toString(),
                    max == null ? null : max.toInstant().toString());
        }
        if (stat instanceof BinaryColumnStatistics || stat instanceof CollectionColumnStatistics) {
            return new StatsPair(null, null);
        }
        return new StatsPair(null, null);
    }

    private record StatsPair(String min, String max) {
    }
}
