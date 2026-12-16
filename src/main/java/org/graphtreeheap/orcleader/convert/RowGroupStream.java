package org.graphtreeheap.orcleader.convert;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.*;
import org.apache.parquet.hadoop.*;
import org.apache.parquet.io.*;
import org.apache.parquet.schema.*;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.plan.ParquetLayout;
import org.graphtreeheap.orcleader.table.*;
import java.io.*;
import java.nio.file.*;
import java.util.*;

/** Writes one bounded logical row group directly to disk, never buffering the complete encoded file. */
final class RowGroupStream implements AutoCloseable {
    private final ParquetFileWriter file;
    private final CodecFactory codecs;
    private final MessageType schema;
    private final List<ParquetCandidate> choices;
    private final ParquetLayout layout;
    private final Map<String, String> metadata;
    RowGroupStream(Path path, MessageType schema, List<ParquetCandidate> choices, ParquetLayout layout, Map<String, String> metadata) throws IOException {
        this.schema = schema; this.choices = List.copyOf(choices); this.layout = layout; this.metadata = metadata;
        codecs = new CodecFactory(new Configuration(), layout.pageBytes());
        ParquetFileWriter opened = null;
        try {
            opened = new ParquetFileWriter(new DiskOutput(path), schema, ParquetFileWriter.Mode.CREATE, 128L << 20, 0);
            opened.start(); file = opened;
        } catch (IOException | RuntimeException | Error e) {
            if (opened != null) try { opened.close(); } catch (IOException close) { e.addSuppressed(close); }
            codecs.release(); throw e;
        }
    }
    void group(Table table) throws IOException {
        var allocator = new HeapByteBufferAllocator();
        file.startBlock(table.rowCount());
        for (int c = 0; c < table.columns().size(); c++) {
            var column = table.columns().get(c); var candidate = choices.get(c);
            var one = new MessageType(schema.getName(), schema.getType(c));
            var props = ParquetProperties.builder().withPageSize(layout.pageBytes()).withDictionaryPageSize(layout.dictionaryBytes())
                    .withDictionaryEncoding(candidate.encoding() == Encoding.RLE_DICTIONARY).withAllocator(allocator)
                    .withPageWriteChecksumEnabled(false).withStatisticsTruncateLength(4096)
                    .withValuesWriterFactory(new FixedValuesWriterFactory(candidate.encoding(), column.type(),
                            Math.min(1024, layout.pageBytes()), layout.pageBytes(), layout.dictionaryBytes(), allocator)).build();
            var compressor = candidate.level() < 0 ? codecs.getCompressor(candidate.codec()) : codecs.getCompressor(candidate.codec(), candidate.level());
            try (var pages = new ColumnChunkPageWriteStore(compressor, one, allocator, props.getColumnIndexTruncateLength(), false);
                 ColumnWriteStore store = props.newColumnWriteStore(one, pages)) {
                ColumnWriter values = store.getColumnWriter(one.getColumns().get(0));
                int definition = schema.getType(c).getRepetition() == Type.Repetition.REQUIRED ? 0 : 1;
                for (int row = 0; row < table.rowCount(); row++) { ParquetColumnWriter.writeValue(values, column, row, definition); store.endRecord(); }
                store.flush(); pages.flushToFileWriter(file);
            }
        }
        file.endBlock();
    }
    void finish() throws IOException { file.end(metadata); }
    @Override public void close() throws IOException {
        try { file.close(); } finally { codecs.release(); }
    }
    static void capabilities(List<ParquetCandidate> choices, ParquetLayout layout) throws IOException {
        var factory = new CodecFactory(new Configuration(), layout.pageBytes());
        try {
            byte[] sample = "orcleader-codec-preflight".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            for (var candidate : new LinkedHashSet<>(choices)) {
                var codec = candidate.level() < 0 ? factory.getCompressor(candidate.codec()) : factory.getCompressor(candidate.codec(), candidate.level());
                var encoded = codec.compress(org.apache.parquet.bytes.BytesInput.from(sample));
                var decoded = factory.getDecompressor(candidate.codec()).decompress(encoded, sample.length).toByteArray();
                if (!Arrays.equals(sample, decoded)) throw new IOException("codec preflight mismatch: " + candidate);
            }
        } catch (RuntimeException | LinkageError e) { throw new IOException("codec unavailable for conversion", e); }
        finally { factory.release(); }
    }
    private record DiskOutput(Path path) implements OutputFile {
        @Override public PositionOutputStream create(long ignored) throws IOException { return stream(); }
        @Override public PositionOutputStream createOrOverwrite(long ignored) throws IOException { return stream(); }
        private PositionOutputStream stream() throws IOException {
            var output = Files.newOutputStream(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            return new PositionOutputStream() {
                long position;
                @Override public long getPos() { return position; }
                @Override public void write(int value) throws IOException { output.write(value); position++; }
                @Override public void write(byte[] bytes, int offset, int length) throws IOException { output.write(bytes, offset, length); position += length; }
                @Override public void flush() throws IOException { output.flush(); }
                @Override public void close() throws IOException { output.close(); }
            };
        }
        @Override public boolean supportsBlockSize() { return false; }
        @Override public long defaultBlockSize() { return 0; }
    }
}
