package org.graphtreeheap.orcleader.bench;

import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.OffsetIndex;
import org.apache.parquet.format.Util;
import org.graphtreeheap.orcleader.table.Table;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** A verified real write, with format-native metadata for the size model. */
public record ParquetProbe(long bytes, FileMetaData footer, List<Chunk> chunks) {
    public record Chunk(long rows, ColumnChunk metadata, OffsetIndex offsetIndex) {
        public long dataBytes() { return metadata.getMeta_data().getTotal_compressed_size(); }
        public long uncompressedBytes() { return metadata.getMeta_data().getTotal_uncompressed_size(); }
        public long start() {
            var m = metadata.getMeta_data();
            return m.isSetDictionary_page_offset() ? Math.min(m.getDictionary_page_offset(), m.getData_page_offset()) : m.getData_page_offset();
        }
        public int columnIndexBytes() { return metadata.isSetColumn_index_length() ? metadata.getColumn_index_length() : 0; }
        public int offsetIndexBytes() { return metadata.isSetOffset_index_length() ? metadata.getOffset_index_length() : 0; }
        public long indexBytes() { return (long) columnIndexBytes() + offsetIndexBytes(); }
        public List<String> encodings() { return metadata.getMeta_data().getEncodings().stream().map(Enum::name).sorted().toList(); }
        public boolean plainDataPages() {
            var m = metadata.getMeta_data();
            if (!m.isSetEncoding_stats()) return !encodings().contains("RLE_DICTIONARY");
            return m.getEncoding_stats().stream().anyMatch(s -> s.getEncoding() == org.apache.parquet.format.Encoding.PLAIN
                    && s.getPage_type() != org.apache.parquet.format.PageType.DICTIONARY_PAGE && s.getCount() > 0);
        }
    }

    public static ParquetProbe write(Path file, Table table, List<ParquetCandidate> choices, WriteLayout layout,
                                      long payloadBudget) throws IOException {
        try {
            TableFileWriter.parquet(file, table, choices, layout);
            Table decoded = OracleInput.read(file, null, table.rowCount(), payloadBudget);
            if (!table.columns().equals(decoded.columns())) throw new IOException("Parquet probe round-trip mismatch");
            return inspect(file);
        } finally { Files.deleteIfExists(file); }
    }
    public static ParquetProbe inspect(Path file) throws IOException {
        try (RandomAccessFile input = new RandomAccessFile(file.toFile(), "r")) {
            long size = input.length();
            input.seek(size - 8);
            int footerBytes = Integer.reverseBytes(input.readInt());
            if (footerBytes < 0 || footerBytes > size - 12) throw new IOException("invalid Parquet footer size");
            input.seek(size - 8 - footerBytes);
            byte[] bytes = new byte[footerBytes]; input.readFully(bytes);
            FileMetaData footer = Util.readFileMetaData(new ByteArrayInputStream(bytes));
            List<Chunk> chunks = new ArrayList<>();
            for (var group : footer.getRow_groups()) for (ColumnChunk chunk : group.getColumns()) {
                OffsetIndex offsets = null;
                if (chunk.isSetOffset_index_offset()) {
                    input.seek(chunk.getOffset_index_offset());
                    byte[] encoded = new byte[chunk.getOffset_index_length()]; input.readFully(encoded);
                    offsets = Util.readOffsetIndex(new ByteArrayInputStream(encoded));
                }
                chunks.add(new Chunk(group.getNum_rows(), chunk, offsets));
            }
            return new ParquetProbe(size, footer, List.copyOf(chunks));
        }
    }

}
