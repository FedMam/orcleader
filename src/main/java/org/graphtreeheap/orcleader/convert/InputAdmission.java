package org.graphtreeheap.orcleader.convert;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.*;
import org.graphtreeheap.orcleader.bench.OrcInspection;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Locale;

/** Physical input limits shared by planning and conversion, before retaining samples. */
public final class InputAdmission {
    private InputAdmission() { }

    public static void check(Path input, long limit) throws IOException {
        String name = input.getFileName().toString().toLowerCase(Locale.ROOT);
        if (name.endsWith(".parquet")) {
            for (var group : FileInspection.readFooter(input).getRow_groups()) {
                long bytes = 0;
                for (var chunk : group.getColumns()) {
                    if (!chunk.isSetMeta_data()) throw new IOException("Parquet chunk lacks readable size metadata");
                    long size = chunk.getMeta_data().getTotal_uncompressed_size();
                    if (size < 0 || size > limit - bytes) throw new IOException("selected Parquet row group exceeds " + limit + " byte limit");
                    bytes += size;
                }
            }
        } else if (name.endsWith(".orc")) {
            OrcInspection.checkTail(input);
            try (var reader = OrcFile.createReader(new org.apache.hadoop.fs.Path(input.toAbsolutePath().toString()), OrcFile.readerOptions(new Configuration()))) {
                for (var stripe : reader.getStripes()) if (stripe.getLength() > limit) throw new IOException("ORC stripe exceeds decode byte limit");
                for (var stats : reader.getStripeStatistics()) {
                    long variable = 0;
                    for (var field : reader.getSchema().getChildren()) if (field.getCategory() == TypeDescription.Category.STRING || field.getCategory() == TypeDescription.Category.BINARY) {
                        long bytes = SourceDescription.variableBytes(stats.getColumn(field.getId()), field.getCategory());
                        if (bytes < 0 || bytes > limit - variable) throw new IOException("ORC variable-length stripe data exceeds decode limit or lacks size statistics");
                        variable += bytes;
                    }
                }
            }
        }
    }

    static void forNormalization(Path input, long limit) throws IOException {
        org.graphtreeheap.orcleader.corpus.FlatSourceSchema.inspect(input);
        OrcInspection.checkTail(input);
        try (var reader = OrcFile.createReader(new org.apache.hadoop.fs.Path(input.toAbsolutePath().toString()), OrcFile.readerOptions(new Configuration()));
             var rows = (org.apache.orc.impl.RecordReaderImpl) reader.rows()) {
            if (reader.getColumnEncryptionKeys().length > 0) throw new IOException("encrypted ORC normalization is not supported");
            for (var field : reader.getSchema().getChildren()) if (field.getCategory() == TypeDescription.Category.CHAR || field.getCategory() == TypeDescription.Category.VARCHAR) {
                throw new IOException("ORC CHAR/VARCHAR normalization requires an explicit semantic mapping");
            }
            var statistics = reader.getStripeStatistics();
            for (int i = 0; i < reader.getStripes().size(); i++) {
                var stripe = reader.getStripes().get(i);
                if (stripe.getLength() > limit) throw new IOException("stored ORC stripe exceeds normalization decode limit");
                var footer = rows.readStripeFooter(stripe); long dictionaries = 0;
                for (var field : reader.getSchema().getChildren()) if (field.getCategory() == TypeDescription.Category.STRING || field.getCategory() == TypeDescription.Category.BINARY) {
                    long bytes = SourceDescription.variableBytes(statistics.get(i).getColumn(field.getId()), field.getCategory());
                    if (bytes < 0) throw new IOException("invalid ORC variable-length size statistics");
                    var kind = footer.getColumns(field.getId()).getKind();
                    if (kind == OrcProto.ColumnEncoding.Kind.DICTIONARY || kind == OrcProto.ColumnEncoding.Kind.DICTIONARY_V2) {
                        if (bytes < 0 || bytes > limit - dictionaries) throw new IOException("ORC dictionary payload exceeds normalization decode limit");
                        dictionaries += bytes;
                    }
                }
            }
        }
    }
}
