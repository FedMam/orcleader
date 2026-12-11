package org.graphtreeheap.orcleader.bench;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.*;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.*;
import org.apache.parquet.hadoop.*;
import org.apache.parquet.schema.MessageType;
import org.graphtreeheap.orcleader.corpus.OrcTableReader;
import org.graphtreeheap.orcleader.table.*;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** Real multi-column files used only by the bounded whole-file measurement harness. */
public final class TableFileWriter {
    private TableFileWriter() { }

    public static void parquet(Path path, Table table, List<ParquetCandidate> candidates, WriteLayout layout)
            throws IOException {
        if (candidates.size() != table.columns().size()) throw new IllegalArgumentException("candidate count");
        MessageType schema = new MessageType("orcleader", table.columns().stream()
                .map(c -> (org.apache.parquet.schema.Type) ParquetColumnWriter.primitiveFor(c.name(), c.type())).toList());
        var allocator = new HeapByteBufferAllocator();
        var output = new InMemoryOutputFile();
        CodecFactory codecs = new CodecFactory(new Configuration(), layout.pageBytes());
        try (ParquetFileWriter file = new ParquetFileWriter(output, schema,
                ParquetFileWriter.Mode.CREATE, 128L * 1024 * 1024, 0)) {
            file.start();
            for (int offset = 0; offset < table.rowCount(); offset += layout.rowGroupRows()) {
                int count = Math.min(layout.rowGroupRows(), table.rowCount() - offset);
                file.startBlock(count);
                for (int c = 0; c < table.columns().size(); c++) {
                    Column column = table.columns().get(c);
                    ParquetCandidate candidate = candidates.get(c);
                    MessageType one = ParquetColumnWriter.schemaFor(column);
                    ParquetProperties props = ParquetProperties.builder().withPageSize(layout.pageBytes())
                            .withDictionaryPageSize(layout.dictionaryBytes())
                            .withDictionaryEncoding(candidate.encoding() == Encoding.RLE_DICTIONARY)
                            .withAllocator(allocator).withPageWriteChecksumEnabled(false)
                            .withValuesWriterFactory(new FixedValuesWriterFactory(candidate.encoding(), column.type(),
                                    Math.min(1024, layout.pageBytes()), layout.pageBytes(), layout.dictionaryBytes(), allocator))
                            .build();
                    var compressor = candidate.level() < 0 ? codecs.getCompressor(candidate.codec())
                            : codecs.getCompressor(candidate.codec(), candidate.level());
                    try (var pages = new ColumnChunkPageWriteStore(compressor, one, allocator,
                            props.getColumnIndexTruncateLength(), false);
                         ColumnWriteStore store = props.newColumnWriteStore(one, pages)) {
                        ColumnWriter values = store.getColumnWriter(one.getColumns().get(0));
                        for (int row = offset; row < offset + count; row++) {
                            ParquetColumnWriter.writeValue(values, column, row);
                            store.endRecord();
                        }
                        store.flush();
                        pages.flushToFileWriter(file);
                    }
                }
                file.endBlock();
            }
            file.end(Map.of());
        } finally {
            codecs.release();
        }
        Files.write(path, output.toByteArray());
    }

    public static void orc(Path path, Table table, OrcCandidate candidate, WriteLayout layout) throws IOException {
        TypeDescription schema = TypeDescription.createStruct();
        for (Column column : table.columns()) schema.addField(column.name(), OrcColumnWriter.orcType(column.type()));
        Configuration conf = new Configuration();
        OrcConf.COMPRESSION_STRATEGY.setString(conf, candidate.compressionStrategy().name());
        var options = OrcFile.writerOptions(conf).setSchema(schema).useUTCTimestamp(true)
                .compress(candidate.codec()).encodingStrategy(candidate.encodingStrategy())
                .stripeSize(layout.stripeBytes()).bufferSize(layout.compressionBlockBytes())
                .rowIndexStride(layout.rowIndexStride()).overwrite(true);
        var stream = new org.apache.hadoop.fs.FSDataOutputStream(
                Files.newOutputStream(path), new org.apache.hadoop.fs.FileSystem.Statistics("orcleader"));
        options.physicalWriter(new OrcPhysicalWriter(stream, options));
        try (Writer writer = OrcFile.createWriter(new org.apache.hadoop.fs.Path(path.toAbsolutePath().toString()), options)) {
            for (Column column : table.columns()) if (column.type().isTimestamp()) {
                String unit = column.type().kind() == ColumnType.Kind.TIMESTAMP_MILLIS ? "millis" : "micros";
                writer.addUserMetadata(OrcTableReader.TIMESTAMP_UNIT_KEY + "." + column.name(),
                        ByteBuffer.wrap(unit.getBytes(StandardCharsets.UTF_8)));
            }
            VectorizedRowBatch batch = schema.createRowBatch();
            for (int c = 0; c < table.columns().size(); c++) {
                batch.cols[c] = OrcColumnWriter.vectorFor(table.columns().get(c), batch.getMaxSize());
            }
            for (int offset = 0; offset < table.rowCount(); offset += batch.getMaxSize()) {
                batch.reset();
                batch.size = Math.min(batch.getMaxSize(), table.rowCount() - offset);
                for (int c = 0; c < table.columns().size(); c++) {
                    OrcColumnWriter.fill(table.columns().get(c), batch.cols[c], offset, batch.size);
                }
                writer.addRowBatch(batch);
            }
        }
    }
}
