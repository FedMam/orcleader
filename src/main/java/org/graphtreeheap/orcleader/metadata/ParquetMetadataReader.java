package org.graphtreeheap.orcleader.metadata;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** Reads Parquet file and column metadata from the footer. */
final class ParquetMetadataReader {

    private ParquetMetadataReader() {
    }

    static FileMetadata read(Path path, List<String> selectedColumns) throws IOException {
        Configuration conf = new Configuration();
        org.apache.hadoop.fs.Path hadoopPath =
                new org.apache.hadoop.fs.Path(path.toAbsolutePath().toString());
        try (ParquetFileReader file = ParquetFileReader.open(HadoopInputFile.fromPath(hadoopPath, conf))) {
            ParquetMetadata footer = file.getFooter();
            MessageType schema = footer.getFileMetaData().getSchema();
            List<Leaf> leaves = leaves(schema, selectedColumns);

            Map<String, List<ColumnChunkMetaData>> chunksByPath = new LinkedHashMap<>();
            Set<String> codecs = new TreeSet<>();
            long rows = 0;
            for (BlockMetaData block : footer.getBlocks()) {
                rows += block.getRowCount();
                for (ColumnChunkMetaData chunk : block.getColumns()) {
                    chunksByPath.computeIfAbsent(pathOf(chunk), key -> new ArrayList<>()).add(chunk);
                    codecs.add(chunk.getCodec().name());
                }
            }

            List<ColumnMetadata> columns = new ArrayList<>(leaves.size());
            for (Leaf leaf : leaves) {
                columns.add(columnMetadata(leaf, chunksByPath.getOrDefault(leaf.path(), List.of())));
            }

            Map<String, String> properties = footer.getFileMetaData().getKeyValueMetaData();
            String createdBy = footer.getFileMetaData().getCreatedBy();
            return new FileMetadata(
                    path,
                    "PARQUET",
                    Files.size(path),
                    rows,
                    true,
                    footer.getBlocks().size(),
                    String.join("+", codecs),
                    createdBy,
                    "",
                    properties == null ? Map.of() : properties,
                    columns);
        }
    }

    private static List<Leaf> leaves(MessageType schema, List<String> selectedColumns) {
        Set<String> wanted = selectedColumns == null || selectedColumns.isEmpty()
                ? null : new LinkedHashSet<>(selectedColumns);
        List<Leaf> leaves = new ArrayList<>();
        for (org.apache.parquet.column.ColumnDescriptor descriptor : schema.getColumns()) {
            String[] segments = descriptor.getPath();
            String path = String.join(".", segments);
            String name = segments[segments.length - 1];
            if (wanted != null && !wanted.contains(path) && !wanted.contains(name)) {
                continue;
            }
            boolean nullable = false;
            GroupType parent = schema;
            for (String segment : segments) {
                Type type = parent.getType(segment);
                nullable |= type.isRepetition(Type.Repetition.OPTIONAL);
                if (!type.isPrimitive()) {
                    parent = type.asGroupType();
                }
            }
            leaves.add(new Leaf(name, path, descriptor.getPrimitiveType(), nullable,
                    descriptor.getMaxRepetitionLevel() > 0, segments.length - 1,
                    descriptor.getMaxDefinitionLevel(), descriptor.getMaxRepetitionLevel()));
        }
        return leaves;
    }

    private static String pathOf(ColumnChunkMetaData chunk) {
        return String.join(".", chunk.getPath().toArray());
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static ColumnMetadata columnMetadata(Leaf leaf, List<ColumnChunkMetaData> chunks) {
        long compressed = 0;
        long uncompressed = 0;
        long valueCount = 0;
        Set<String> encodings = new TreeSet<>();
        Set<String> codecs = new LinkedHashSet<>();
        boolean dictionary = false;
        Statistics merged = Statistics.createStats(leaf.primitive());

        for (ColumnChunkMetaData chunk : chunks) {
            compressed += chunk.getTotalSize();
            uncompressed += chunk.getTotalUncompressedSize();
            valueCount += chunk.getValueCount();
            for (org.apache.parquet.column.Encoding encoding : chunk.getEncodings()) {
                encodings.add(encoding.name());
                if (encoding == org.apache.parquet.column.Encoding.RLE_DICTIONARY
                        || encoding == org.apache.parquet.column.Encoding.PLAIN_DICTIONARY) {
                    dictionary = true;
                }
            }
            dictionary |= chunk.hasDictionaryPage();
            codecs.add(chunk.getCodec().name());
            Statistics<?> stats = chunk.getStatistics();
            if (stats != null) {
                merged.mergeStatistics(stats);
            }
        }

        String min = null;
        String max = null;
        Long nullCount = null;
        if (chunks.size() > 0 && merged.hasNonNullValue()) {
            try {
                min = merged.minAsString();
                max = merged.maxAsString();
            } catch (RuntimeException ignored) {
                // Some writers produce unusable statistics; the profile still works.
            }
        }
        if (chunks.size() > 0 && merged.isNumNullsSet()) {
            nullCount = merged.getNumNulls();
        }

        return new ColumnMetadata(
                leaf.name(),
                leaf.path(),
                leaf.primitive().getPrimitiveTypeName().name(),
                leaf.primitive().getLogicalTypeAnnotation() == null
                        ? "" : leaf.primitive().getLogicalTypeAnnotation().toString(),
                leaf.nullable(),
                leaf.repeated(),
                leaf.depth(),
                leaf.maxDefinitionLevel(),
                leaf.maxRepetitionLevel(),
                valueCount,
                compressed,
                uncompressed,
                String.join("+", encodings),
                String.join("+", codecs),
                dictionary,
                min,
                max,
                nullCount,
                null);
    }

    private record Leaf(
            String name,
            String path,
            PrimitiveType primitive,
            boolean nullable,
            boolean repeated,
            int depth,
            int maxDefinitionLevel,
            int maxRepetitionLevel) {
    }
}
