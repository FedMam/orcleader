package org.graphtreeheap.orcleader.convert;

import org.apache.parquet.format.*;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.graphtreeheap.orcleader.bench.ParquetCandidate;
import org.graphtreeheap.orcleader.plan.ParquetPlan;
import java.io.*;
import java.nio.file.*;
import java.util.*;

record FileInspection(long rowGroups, long dataBytes, long indexBytes, long footerBytes, List<List<String>> encodings) {
    static int footerSize(Path path) throws IOException {
        try (var input = new RandomAccessFile(path.toFile(), "r")) {
            long size = input.length();
            if (size < 12 || input.readInt() != 0x50415231) throw new IOException("expected an unencrypted Parquet file");
            input.seek(size - 8); int length = Integer.reverseBytes(input.readInt());
            if (input.readInt() != 0x50415231 || length < 0 || length > 64L << 20 || length > size - 12) throw new IOException("invalid/oversized Parquet footer");
            return length;
        }
    }
    static FileMetaData readFooter(Path path) throws IOException {
        int size = footerSize(path);
        try (var input = new RandomAccessFile(path.toFile(), "r")) {
            input.seek(input.length() - 8 - size); byte[] bytes = new byte[size]; input.readFully(bytes);
            return Util.readFileMetaData(new ByteArrayInputStream(bytes));
        }
    }
    static FileInspection check(Path path, ParquetPlan plan, ConversionSchema schema, List<ParquetCandidate> choices,
                                Map<String, String> metadata, ConversionOptions options) throws IOException {
        int size = footerSize(path);
        FileMetaData footer = readFooter(path);
        var converted = new ParquetMetadataConverter().fromParquetMetadata(footer).getFileMetaData();
        if (!converted.getSchema().equals(schema.parquet()) || !converted.getKeyValueMetaData().equals(metadata)) throw new IOException("output schema/metadata/settings receipt mismatch");
        var layout = plan.selected().layout();
        long groups = (plan.source().rows() - 1) / layout.rowGroupRows() + 1;
        if (footer.getNum_rows() != plan.source().rows() || footer.getRow_groupsSize() != groups
                || groups > options.maxColumnChunks() / choices.size()) throw new IOException("output row groups/row count mismatch");
        long rows = 0, data = 0, indexes = 0;
        var observed = new ArrayList<Set<String>>();
        for (int c = 0; c < choices.size(); c++) observed.add(new TreeSet<>());
        for (var group : footer.getRow_groups()) {
            long expectedRows = Math.min(layout.rowGroupRows(), plan.source().rows() - rows);
            if (group.getNum_rows() != expectedRows || group.getColumnsSize() != choices.size()) throw new IOException("output layout differs from plan");
            for (int c = 0; c < choices.size(); c++) {
                var chunk = group.getColumns().get(c); var m = chunk.getMeta_data(); var choice = choices.get(c);
                if (!m.getCodec().name().equals(choice.codec().name()) || m.getNum_values() != expectedRows
                        || !m.getPath_in_schema().equals(List.of(plan.schema().get(c).name())) || !m.isSetEncoding_stats()) throw new IOException("output column settings mismatch");
                for (var stat : m.getEncoding_stats()) if (stat.getCount() > 0 && stat.getPage_type() != PageType.DICTIONARY_PAGE) {
                    String encoding = stat.getEncoding().name(); observed.get(c).add(encoding);
                    boolean allowed = choice.encoding() == org.apache.parquet.column.Encoding.RLE_DICTIONARY
                            ? encoding.equals("RLE_DICTIONARY") || encoding.equals("PLAIN") : encoding.equals(choice.encoding().name());
                    if (!allowed) throw new IOException("unexpected data-page encoding for " + plan.schema().get(c).name());
                }
                data = Math.addExact(data, m.getTotal_compressed_size());
                indexes += (chunk.isSetColumn_index_length() ? chunk.getColumn_index_length() : 0L)
                        + (chunk.isSetOffset_index_length() ? chunk.getOffset_index_length() : 0L);
            }
            rows += group.getNum_rows();
        }
        if (data < 0 || indexes < 0 || Math.addExact(data, Math.addExact(indexes, size + 12L)) != Files.size(path)) throw new IOException("output byte accounting mismatch");
        return new FileInspection(groups, data, indexes, size, observed.stream().map(s -> List.copyOf(s)).toList());
    }
}
