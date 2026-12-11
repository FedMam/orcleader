package org.graphtreeheap.orcleader.bench;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.Type;
import org.graphtreeheap.orcleader.corpus.CorpusIO;
import org.graphtreeheap.orcleader.corpus.CsvOptions;
import org.graphtreeheap.orcleader.corpus.OrcTableReader;
import org.graphtreeheap.orcleader.corpus.ParquetTableReader;
import org.graphtreeheap.orcleader.corpus.ScanLimits;
import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.Table;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** Schema admission and bounded materialization for the small-table oracle. */
public final class OracleInput {
    private OracleInput() { }

    public static Table read(Path path, CsvOptions options, int maxRows, long maxBytes) throws IOException {
        ScanLimits limits = new ScanLimits(maxRows, maxBytes);
        Schema source = inspectSchema(path);
        if (source.rows() > maxRows) throw new IOException("whole-file oracle input exceeds row budget");
        List<Table> batches = new ArrayList<>();
        CorpusIO.scan(path, List.of(), options, limits, batches::add);
        int rows = batches.stream().mapToInt(Table::rowCount).sum();
        if (rows == 0) throw new IOException("whole-file oracle requires a nonempty table");
        List<Column> columns = new ArrayList<>();
        for (int c = 0; c < batches.get(0).columns().size(); c++) {
            int index = c;
            columns.add(Column.concatenate(batches.stream().map(b -> b.columns().get(index)).toList()));
        }
        if (source.rows() >= 0 && source.rows() != rows) throw new IOException("incomplete source scan");
        if (!source.fields().isEmpty() && !source.fields().equals(columns.stream().map(Column::name).toList())) {
            throw new IOException("whole-file oracle refuses omitted or reordered source fields");
        }
        return Table.of(columns, rows);
    }

    private record Schema(long rows, List<String> fields) { }

    private static Schema inspectSchema(Path path) throws IOException {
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
                return new Schema(reader.getRecordCount(), schema.getFields().stream().map(Type::getName).toList());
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
                return new Schema(reader.getNumberOfRows(), List.copyOf(schema.getFieldNames()));
            }
        }
        return new Schema(-1, List.of());
    }

    private static IOException unsupported(String field) {
        return new IOException("whole-file oracle refuses unsupported source field: " + field);
    }
}
