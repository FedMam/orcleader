package org.graphtreeheap.orcleader.corpus;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.Type;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;

/** Shared flat-schema admission, including unsupported non-leaf nodes. */
public final class FlatSourceSchema {
    private FlatSourceSchema() { }

    public record Description(long rows, List<String> fields, String rawSchema) { }

    public static Description inspect(Path path) throws IOException {
        String name = path.getFileName().toString().toLowerCase(Locale.ROOT);
        var input = new org.apache.hadoop.fs.Path(path.toAbsolutePath().toString());
        if (name.endsWith(".parquet")) {
            try (var reader = ParquetFileReader.open(HadoopInputFile.fromPath(input, new Configuration()))) {
                var schema = reader.getFooter().getFileMetaData().getSchema();
                for (Type field : schema.getFields()) {
                    if (!field.isPrimitive() || field.getRepetition() == Type.Repetition.REPEATED
                            || ParquetTableReader.mapType(field.asPrimitiveType()) == null) {
                        throw unsupported(field.getName());
                    }
                }
                return new Description(reader.getRecordCount(), schema.getFields().stream().map(Type::getName).toList(), schema.toString());
            }
        }
        if (name.endsWith(".orc")) {
            try (var reader = OrcFile.createReader(input, OrcFile.readerOptions(new Configuration()).useUTCTimestamp(true))) {
                var schema = reader.getSchema();
                if (schema.getCategory() != TypeDescription.Category.STRUCT
                        || schema.getChildren() == null || schema.getChildren().isEmpty()) throw unsupported("<root>");
                for (int i = 0; i < schema.getChildren().size(); i++) {
                    if (OrcTableReader.mapType(schema.getChildren().get(i)) == null) {
                        throw unsupported(schema.getFieldNames().get(i));
                    }
                }
                return new Description(reader.getNumberOfRows(), List.copyOf(schema.getFieldNames()), schema.toString());
            }
        }
        return new Description(-1, List.of(), "decoded-csv-tokens");
    }

    private static IOException unsupported(String field) {
        return new IOException("unsupported flat source field: " + field);
    }
}
