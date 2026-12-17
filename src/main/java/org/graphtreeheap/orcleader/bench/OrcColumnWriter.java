package org.graphtreeheap.orcleader.bench;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DecimalColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.serde2.io.HiveDecimalWritable;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcConf;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.graphtreeheap.orcleader.corpus.OrcTableReader;
import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.ColumnType;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;

/**
 * Writes one column as a one-column ORC file.
 *
 * <p>ORC chooses encodings adaptively, so the candidate space is codec plus
 * encoding/compression strategy. Bytes are counted by a stream wrapper even
 * though ORC requires a path for read-back verification.
 */
public final class OrcColumnWriter {

    private OrcColumnWriter() {
    }

    public static OrcWriteResult write(Path file, Column column, OrcCandidate candidate) throws IOException {
        Objects.requireNonNull(file, "file");
        TypeDescription schema = TypeDescription.createStruct().addField(column.name(), orcType(column.type()));
        Configuration conf = new Configuration();
        OrcConf.COMPRESSION_STRATEGY.setString(conf, candidate.compressionStrategy().name());

        OrcFile.WriterOptions options = OrcFile.writerOptions(conf)
                .setSchema(schema)
                .useUTCTimestamp(true)
                .compress(candidate.codec())
                .encodingStrategy(candidate.encodingStrategy())
                .overwrite(true);

        Files.deleteIfExists(file);
        CountingOutputStream counter = new CountingOutputStream(
                new BufferedOutputStream(Files.newOutputStream(file), 64 * 1024));
        FSDataOutputStream stream = new FSDataOutputStream(counter, new FileSystem.Statistics("orcleader"));
        options.physicalWriter(new OrcPhysicalWriter(stream, options));

        long start = System.nanoTime();
        try (Writer writer = OrcFile.createWriter(
                new org.apache.hadoop.fs.Path(file.toAbsolutePath().toString()), options)) {
            if (column.type().isTimestamp()) {
                String unit = column.type().kind() == ColumnType.Kind.TIMESTAMP_MILLIS
                        ? "millis" : "micros";
                writer.addUserMetadata(OrcTableReader.TIMESTAMP_UNIT_KEY,
                        java.nio.ByteBuffer.wrap(unit.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
            }
            VectorizedRowBatch batch = schema.createRowBatch();
            ColumnVector vector = vectorFor(column, batch.getMaxSize());
            batch.cols[0] = vector;
            for (int offset = 0; offset < column.size(); offset += batch.getMaxSize()) {
                int count = Math.min(batch.getMaxSize(), column.size() - offset);
                vector.reset();
                batch.size = count;
                fill(column, vector, offset, count);
                writer.addRowBatch(batch);
            }
        }
        long writeNanos = System.nanoTime() - start;
        long streamedBytes = counter.getCount();
        long fileBytes = Files.size(file);
        if (streamedBytes != fileBytes) {
            throw new IOException("ORC stream count " + streamedBytes + " != file size " + fileBytes);
        }
        return new OrcWriteResult(file, fileBytes, writeNanos);
    }

    public static TypeDescription orcType(ColumnType type) {
        return switch (type.kind()) {
            case BOOLEAN -> TypeDescription.createBoolean();
            case INT32 -> TypeDescription.createInt();
            case INT64 -> TypeDescription.createLong();
            case DATE -> TypeDescription.createDate();
            case TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> TypeDescription.createTimestamp();
            case FLOAT -> TypeDescription.createFloat();
            case DOUBLE -> TypeDescription.createDouble();
            case STRING -> TypeDescription.createString();
            case BINARY -> TypeDescription.createBinary();
            case DECIMAL -> TypeDescription.createDecimal()
                    .withScale(type.scale())
                    .withPrecision(type.precision());
        };
    }

    static ColumnVector vectorFor(Column column, int capacity) {
        return switch (column.type().kind()) {
            case BOOLEAN, INT32, INT64, DATE -> new LongColumnVector(capacity);
            case TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> new TimestampColumnVector(capacity);
            case FLOAT, DOUBLE -> new DoubleColumnVector(capacity);
            case STRING, BINARY -> new BytesColumnVector(capacity);
            case DECIMAL -> new DecimalColumnVector(capacity,
                    column.type().precision(), column.type().scale());
        };
    }

    static void fill(Column column, ColumnVector vector, int offset, int count) {
        fill(column, vector, offset, count, 0);
    }

    static void fill(Column column, ColumnVector vector, int offset, int count, int destination) {
        if (column.hasNulls()) {
            vector.noNulls = false;
        }
        for (int i = 0; i < count; i++) {
            int row = offset + i;
            int target = destination + i;
            if (column.isNull(row)) {
                vector.isNull[target] = true;
                continue;
            }
            switch (column.type().kind()) {
                case BOOLEAN -> ((LongColumnVector) vector).vector[target] = column.booleanValue(row) ? 1 : 0;
                case INT32, DATE -> ((LongColumnVector) vector).vector[target] = column.intValue(row);
                case INT64 -> ((LongColumnVector) vector).vector[target] = column.longValue(row);
                case TIMESTAMP_MILLIS -> storeTimestamp((TimestampColumnVector) vector, target,
                        column.longValue(row) * 1_000L);
                case TIMESTAMP_MICROS -> storeTimestamp((TimestampColumnVector) vector, target,
                        column.longValue(row));
                case FLOAT -> ((DoubleColumnVector) vector).vector[target] = column.floatValue(row);
                case DOUBLE -> ((DoubleColumnVector) vector).vector[target] = column.doubleValue(row);
                case STRING, BINARY -> ((BytesColumnVector) vector).setVal(target, column.bytesValue(row));
                case DECIMAL -> ((DecimalColumnVector) vector).set(target,
                        new HiveDecimalWritable(HiveDecimal.create(
                                new BigInteger(column.bytesValue(row)), column.type().scale())));
            }
        }
    }

    /**
     * The writer uses UTC for wall-clock timestamps, matching the sample model
     * without converting through a local zone or its daylight-saving gaps.
     */
    private static void storeTimestamp(TimestampColumnVector vector, int index, long epochMicros) {
        // ORC truncates milliseconds to seconds when writing. Keep the fractional
        // part signed so values between -1 second and zero retain their sign.
        vector.time[index] = epochMicros / 1_000L;
        vector.nanos[index] = (int) (epochMicros % 1_000_000L) * 1_000;
    }

    /** Convenience for tests and callers that want a sane default candidate. */
    public static OrcCandidate defaultCandidate() {
        return new OrcCandidate(CompressionKind.ZSTD, OrcFile.EncodingStrategy.SPEED,
                OrcFile.CompressionStrategy.SPEED);
    }
}
