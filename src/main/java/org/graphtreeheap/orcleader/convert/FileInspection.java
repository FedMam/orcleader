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
                data = Math.addExact(data, m.getTotal_compressed_size());
                indexes += (chunk.isSetColumn_index_length() ? chunk.getColumn_index_length() : 0L)
                        + (chunk.isSetOffset_index_length() ? chunk.getOffset_index_length() : 0L);
            }
            rows += group.getNum_rows();
        }
        if (data < 0 || indexes < 0 || Math.addExact(data, Math.addExact(indexes, size + 12L)) != Files.size(path)) throw new IOException("output byte accounting mismatch");
        inspectPages(path, footer, choices, observed, Files.size(path) - size - 8L);
        return new FileInspection(groups, data, indexes, size, observed.stream().map(s -> List.copyOf(s)).toList());
    }
    private record PageEncoding(PageType type, Encoding encoding) { }

    private static void inspectPages(Path path, FileMetaData footer, List<ParquetCandidate> choices,
                                     List<Set<String>> observed, long footerStart) throws IOException {
        try (var input = new org.apache.parquet.io.LocalInputFile(path).newStream()) {
            for (var group : footer.getRow_groups()) for (int c = 0; c < choices.size(); c++) {
                var metadata = group.getColumns().get(c).getMeta_data();
                long start = metadata.getData_page_offset();
                if (metadata.isSetDictionary_page_offset()) start = Math.min(start, metadata.getDictionary_page_offset());
                long bytes = metadata.getTotal_compressed_size();
                if (start < 4 || bytes < 0 || start > footerStart || bytes > footerStart - start) throw new IOException("invalid column page range");
                long end = start + bytes, values = 0;
                input.seek(start);
                var actual = new HashMap<PageEncoding, Integer>();
                while (input.getPos() < end) {
                    var header = Util.readPageHeader(new HeaderInput(input, Math.min(1L << 20, end - input.getPos())));
                    Encoding encoding;
                    if (header.getType() == PageType.DATA_PAGE && header.isSetData_page_header()) {
                        encoding = header.getData_page_header().getEncoding();
                        values = Math.addExact(values, header.getData_page_header().getNum_values());
                    } else if (header.getType() == PageType.DATA_PAGE_V2 && header.isSetData_page_header_v2()) {
                        encoding = header.getData_page_header_v2().getEncoding();
                        values = Math.addExact(values, header.getData_page_header_v2().getNum_values());
                    } else if (header.getType() == PageType.DICTIONARY_PAGE && header.isSetDictionary_page_header()) {
                        encoding = header.getDictionary_page_header().getEncoding();
                    } else throw new IOException("unexpected/malformed Parquet page type");
                    actual.merge(new PageEncoding(header.getType(), encoding), 1, Math::addExact);
                    if (header.getType() != PageType.DICTIONARY_PAGE) {
                        observed.get(c).add(encoding.name());
                        var chosen = choices.get(c).encoding();
                        boolean allowed = chosen == org.apache.parquet.column.Encoding.RLE_DICTIONARY
                                ? encoding == Encoding.RLE_DICTIONARY || encoding == Encoding.PLAIN : encoding.name().equals(chosen.name());
                        if (!allowed) throw new IOException("unexpected data-page encoding for " + metadata.getPath_in_schema());
                    }
                    int length = header.getCompressed_page_size();
                    if (length < 0 || length > end - input.getPos()) throw new IOException("page exceeds column byte range");
                    input.seek(input.getPos() + length);
                }
                var declared = new HashMap<PageEncoding, Integer>();
                for (var stat : metadata.getEncoding_stats()) {
                    if (stat.getCount() < 0) throw new IOException("negative encoding page count");
                    if (stat.getCount() > 0) declared.merge(new PageEncoding(stat.getPage_type(), stat.getEncoding()), stat.getCount(), Math::addExact);
                }
                if (values != metadata.getNum_values() || !actual.equals(declared)) throw new IOException("page headers disagree with footer encoding statistics/value count");
            }
        }
    }

    /** Header input is bounded by the column range and a separate header byte limit. */
    private static final class HeaderInput extends FilterInputStream {
        private long remaining;
        HeaderInput(InputStream input, long remaining) { super(input); this.remaining = remaining; }
        @Override public int read() throws IOException {
            if (remaining == 0) throw new EOFException("Parquet page header exceeds byte limit");
            int value = in.read(); if (value >= 0) remaining--; return value;
        }
        @Override public int read(byte[] bytes, int offset, int length) throws IOException {
            if (length == 0) return 0;
            if (remaining == 0) throw new EOFException("Parquet page header exceeds byte limit");
            int count = in.read(bytes, offset, (int) Math.min(length, remaining));
            if (count > 0) remaining -= count; return count;
        }
    }

}
