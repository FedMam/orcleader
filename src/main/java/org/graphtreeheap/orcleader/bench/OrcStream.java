package org.graphtreeheap.orcleader.bench;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.orc.*;
import org.graphtreeheap.orcleader.plan.OrcConfiguration;
import org.graphtreeheap.orcleader.table.Table;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.Map;

/** Production and planning share the native streaming writer, without retaining encoded files. */
public final class OrcStream implements AutoCloseable {
    private final Writer writer;
    private final FSDataOutputStream stream;
    private boolean closing;
    private final java.util.List<Boolean> naturalStripes = new java.util.ArrayList<>();
    public java.util.List<Boolean> naturalStripes() { return java.util.List.copyOf(naturalStripes); }
    private final TypeDescription schema;
    private org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch batch;
    private long pendingBytes;
    private final long maxBatchBytes;
    private final long maxWriterBytes;
    private final int batchRows;
    public OrcStream(Path path, TypeDescription schema, OrcConfiguration choice, Map<String, byte[]> metadata) throws IOException {
        this(path, schema, choice, metadata, Integer.MAX_VALUE);
    }
    public OrcStream(Path path, TypeDescription schema, OrcConfiguration choice, Map<String, byte[]> metadata, int maxColumnChunks) throws IOException {
        this(path, schema, choice, metadata, maxColumnChunks, 4L << 20);
    }
    public OrcStream(Path path, TypeDescription schema, OrcConfiguration choice, Map<String, byte[]> metadata, int maxColumnChunks, long maxBatchBytes) throws IOException {
        this(path, schema, choice, metadata, maxColumnChunks, maxBatchBytes, 64L << 20);
    }
    public OrcStream(Path path, TypeDescription schema, OrcConfiguration choice, Map<String, byte[]> metadata, int maxColumnChunks, long maxBatchBytes, long maxWriterBytes) throws IOException {
        this(path, schema, choice, metadata, maxColumnChunks, maxBatchBytes, maxWriterBytes, Long.MAX_VALUE);
    }
    public OrcStream(Path path, TypeDescription schema, OrcConfiguration choice, Map<String, byte[]> metadata, int maxColumnChunks, long maxBatchBytes, long maxWriterBytes, long maxStripeRows) throws IOException {
        this.schema = schema; this.maxBatchBytes = maxBatchBytes; this.maxWriterBytes = maxWriterBytes;
        if (maxStripeRows < 1) throw new IllegalArgumentException("invalid stripe row cap");
        batchRows = (int) Math.min(1024, maxStripeRows);
        if (choice.stripeBytes() > maxWriterBytes || (long) schema.getChildren().size() * choice.compressionBlockBytes() > maxWriterBytes) throw new IOException("ORC minimum writer buffers exceed byte limit");
        if (schema.getChildren().isEmpty() || maxColumnChunks < schema.getChildren().size()) throw new IOException("ORC column cardinality limit exceeded");
        var conf = new Configuration();
        if (maxStripeRows != Long.MAX_VALUE) {
            OrcConf.STRIPE_ROW_COUNT.setLong(conf, maxStripeRows);
            OrcConf.ROWS_BETWEEN_CHECKS.setLong(conf, 1);
        }
        OrcConf.COMPRESSION_STRATEGY.setString(conf, choice.compressionStrategy().name());
        OrcConf.DICTIONARY_KEY_SIZE_THRESHOLD.setDouble(conf, choice.dictionaryThreshold());
        var options = OrcFile.writerOptions(conf).setSchema(schema).useUTCTimestamp(true).setProlepticGregorian(true)
                .compress(choice.codec()).encodingStrategy(choice.encodingStrategy()).stripeSize(choice.stripeBytes())
                .bufferSize(choice.compressionBlockBytes()).enforceBufferSize().rowIndexStride(choice.rowIndexStride())
                .blockPadding(false).overwrite(false).callback(new OrcFile.WriterCallback() {
                    private int stripes;
                    @Override public void preStripeWrite(OrcFile.WriterContext context) throws IOException {
                        naturalStripes.add(!closing);
                        if (++stripes > maxColumnChunks / schema.getChildren().size()) throw new IOException("ORC stripe/column cardinality limit exceeded");
                    }
                    @Override public void preFooterWrite(OrcFile.WriterContext context) { closing = true; }
                });
        stream = new FSDataOutputStream(Files.newOutputStream(path, StandardOpenOption.CREATE_NEW),
                new org.apache.hadoop.fs.FileSystem.Statistics("orcleader"));
        try {
            options.physicalWriter(new OrcPhysicalWriter(stream, options));
            writer = OrcFile.createWriter(new org.apache.hadoop.fs.Path(path.toAbsolutePath().toString()), options);
            for (var entry : metadata.entrySet()) writer.addUserMetadata(entry.getKey(), ByteBuffer.wrap(entry.getValue()));
        } catch (IOException | RuntimeException | Error e) {
            try { stream.close(); } catch (IOException | RuntimeException | Error closing) { e.addSuppressed(closing); }
            throw e;
        }
    }
    public void accept(Table table) throws IOException {
        if (batch == null) {
            batch = schema.createRowBatch(batchRows);
            for (int c = 0; c < table.columns().size(); c++) {
                var column = table.columns().get(c);
                batch.cols[c] = column.type().kind() == org.graphtreeheap.orcleader.table.ColumnType.Kind.DATE
                        ? new org.apache.hadoop.hive.ql.exec.vector.DateColumnVector(batch.getMaxSize()).setUsingProlepticCalendar(true)
                        : OrcColumnWriter.vectorFor(column, batch.getMaxSize());
                if (batch.cols[c] instanceof org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector timestamps) timestamps.setUsingProlepticCalendar(true);
            }
            batch.reset();
        }
        for (int row = 0; row < table.rowCount(); row++) {
            long rowBytes = 0;
            for (var column : table.columns()) rowBytes = Math.addExact(rowBytes, column.rowPayloadBytes(row));
            if (rowBytes > maxBatchBytes - 64L * table.columns().size()) throw new IOException("ORC row exceeds writer batch budget");
            if (batch.size == batch.getMaxSize() || rowBytes > maxBatchBytes - 64L * table.columns().size() - pendingBytes) flush();
            for (int c = 0; c < table.columns().size(); c++) OrcColumnWriter.fill(table.columns().get(c), batch.cols[c], row, 1, batch.size);
            batch.size++; pendingBytes += rowBytes;
        }
    }
    private void flush() throws IOException {
        if (batch != null && batch.size > 0) {
            try {
                writer.addRowBatch(batch);
                if (writer.estimateMemory() > maxWriterBytes) throw new IOException("ORC native writer memory estimate exceeds byte limit");
            } finally { batch.reset(); pendingBytes = 0; }
        }
    }
    @Override public void close() throws IOException {
        try (stream) {
            try { flush(); } catch (IOException | RuntimeException | Error failure) {
                try { writer.close(); } catch (IOException | RuntimeException | Error closing) { failure.addSuppressed(closing); }
                throw failure;
            }
            writer.close();
        }
    }
}
