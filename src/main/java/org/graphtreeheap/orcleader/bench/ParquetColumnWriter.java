package org.graphtreeheap.orcleader.bench;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.bytes.ByteBufferAllocator;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnWriteStore;
import org.apache.parquet.column.ColumnWriter;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.hadoop.CodecFactory;
import org.apache.parquet.hadoop.ColumnChunkPageWriteStore;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.ColumnType;

import java.io.IOException;
import java.util.Collections;
import java.util.stream.Collectors;

/**
 * Writes one column as a one-column Parquet file with an explicitly forced
 * encoding and codec, entirely in memory, and reports the exact bytes.
 */
public final class ParquetColumnWriter {

    private static final int PAGE_SIZE = 1 << 20;
    private static final int DICTIONARY_PAGE_SIZE = 1 << 20;
    private static final int INITIAL_SIZE = 64 * 1024;
    private static final long ROW_GROUP_SIZE = 128L * 1024 * 1024;

    private ParquetColumnWriter() {
    }

    public static ParquetWriteResult write(Column column, ParquetCandidate candidate) throws IOException {
        MessageType schema = schemaFor(column);
        ColumnDescriptor descriptor = schema.getColumns().get(0);
        ByteBufferAllocator allocator = new HeapByteBufferAllocator();

        ParquetProperties properties = ParquetProperties.builder()
                .withPageSize(PAGE_SIZE)
                .withDictionaryPageSize(DICTIONARY_PAGE_SIZE)
                .withDictionaryEncoding(candidate.encoding() == org.apache.parquet.column.Encoding.RLE_DICTIONARY)
                .withAllocator(allocator)
                .withPageWriteChecksumEnabled(false)
                .withValuesWriterFactory(new FixedValuesWriterFactory(
                        candidate.encoding(), column.type(), INITIAL_SIZE, PAGE_SIZE,
                        DICTIONARY_PAGE_SIZE, allocator))
                .build();

        Configuration conf = new Configuration();
        InMemoryOutputFile output = new InMemoryOutputFile();
        CodecFactory codecFactory = new CodecFactory(conf, PAGE_SIZE);
        long start = System.nanoTime();
        try {
            CodecFactory.BytesCompressor compressor = candidate.level() >= 0
                    ? codecFactory.getCompressor(candidate.codec(), candidate.level())
                    : codecFactory.getCompressor(candidate.codec());
            ColumnChunkPageWriteStore pageStore = new ColumnChunkPageWriteStore(
                    compressor, schema, allocator, properties.getColumnIndexTruncateLength(), false);
            ParquetFileWriter fileWriter = new ParquetFileWriter(
                    output, schema, ParquetFileWriter.Mode.CREATE, ROW_GROUP_SIZE, 0);
            fileWriter.start();
            fileWriter.startBlock(column.size());

            ColumnWriteStore writeStore = properties.newColumnWriteStore(schema, pageStore);
            ColumnWriter writer = writeStore.getColumnWriter(descriptor);
            for (int row = 0; row < column.size(); row++) {
                writeValue(writer, column, row);
                writeStore.endRecord();
            }
            writeStore.flush();
            writeStore.close();
            pageStore.flushToFileWriter(fileWriter);
            fileWriter.endBlock();
            fileWriter.end(Collections.emptyMap());
            pageStore.close();
        } finally {
            codecFactory.release();
        }
        long writeNanos = System.nanoTime() - start;

        byte[] bytes = output.toByteArray();
        long uncompressedColumnChunkBytes;
        long compressedColumnChunkBytes;
        String encodings;
        try (ParquetFileReader reader = ParquetFileReader.open(new InMemoryInputFile(bytes))) {
            ColumnChunkMetaData chunk = reader.getFooter().getBlocks().get(0).getColumns().get(0);
            uncompressedColumnChunkBytes = chunk.getTotalUncompressedSize();
            compressedColumnChunkBytes = chunk.getTotalSize();
            encodings = chunk.getEncodings().stream().map(Enum::name).sorted().collect(Collectors.joining("+"));
        }
        return new ParquetWriteResult(bytes, uncompressedColumnChunkBytes, compressedColumnChunkBytes, writeNanos, encodings);
    }

    static void writeValue(ColumnWriter writer, Column column, int row) {
        writeValue(writer, column, row, 1);
    }

    public static void writeValue(ColumnWriter writer, Column column, int row, int definitionLevel) {
        if (column.isNull(row)) {
            if (definitionLevel == 0) throw new IllegalArgumentException("null in required field: " + column.name());
            writer.writeNull(0, 0);
            return;
        }
        switch (column.type().kind()) {
            case BOOLEAN -> writer.write(column.booleanValue(row), 0, definitionLevel);
            case INT32, DATE -> writer.write(column.intValue(row), 0, definitionLevel);
            case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> writer.write(column.longValue(row), 0, definitionLevel);
            case FLOAT -> writer.write(column.floatValue(row), 0, definitionLevel);
            case DOUBLE -> writer.write(column.doubleValue(row), 0, definitionLevel);
            case STRING, BINARY -> writer.write(
                    Binary.fromConstantByteArray(column.bytesValue(row)), 0, definitionLevel);
            case DECIMAL -> writeDecimal(writer, column, row, definitionLevel);
        }
    }

    /**
     * Parquet allows decimals in INT32 (precision <= 9), INT64 (<= 18) and
     * BINARY (up to 38). Using the narrowest legal physical type keeps the
     * measurement honest: a DECIMAL(7,2) column is not 16 bytes per value.
     */
    private static void writeDecimal(ColumnWriter writer, Column column, int row, int definitionLevel) {
        java.math.BigInteger unscaled = new java.math.BigInteger(column.bytesValue(row));
        int precision = column.type().precision();
        if (precision <= 9) {
            writer.write(unscaled.intValueExact(), 0, definitionLevel);
        } else if (precision <= 18) {
            writer.write(unscaled.longValueExact(), 0, definitionLevel);
        } else {
            writer.write(Binary.fromConstantByteArray(column.bytesValue(row)), 0, definitionLevel);
        }
    }

    public static MessageType schemaFor(Column column) {
        PrimitiveType type = primitiveFor(column.name(), column.type());
        return new MessageType("orcleader", type);
    }

    public static PrimitiveType primitiveFor(String name, ColumnType type) {
        PrimitiveType.PrimitiveTypeName physical = switch (type.kind()) {
            case BOOLEAN -> PrimitiveType.PrimitiveTypeName.BOOLEAN;
            case INT32, DATE -> PrimitiveType.PrimitiveTypeName.INT32;
            case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> PrimitiveType.PrimitiveTypeName.INT64;
            case FLOAT -> PrimitiveType.PrimitiveTypeName.FLOAT;
            case DOUBLE -> PrimitiveType.PrimitiveTypeName.DOUBLE;
            case STRING, BINARY -> PrimitiveType.PrimitiveTypeName.BINARY;
            case DECIMAL -> type.precision() <= 9
                    ? PrimitiveType.PrimitiveTypeName.INT32
                    : type.precision() <= 18
                            ? PrimitiveType.PrimitiveTypeName.INT64
                            : PrimitiveType.PrimitiveTypeName.BINARY;
        };
        Types.PrimitiveBuilder<PrimitiveType> builder = Types.optional(physical);
        LogicalTypeAnnotation annotation = switch (type.kind()) {
            case STRING -> LogicalTypeAnnotation.stringType();
            case DATE -> LogicalTypeAnnotation.dateType();
            case TIMESTAMP_MILLIS -> LogicalTypeAnnotation.timestampType(
                    true, LogicalTypeAnnotation.TimeUnit.MILLIS);
            case TIMESTAMP_MICROS -> LogicalTypeAnnotation.timestampType(
                    true, LogicalTypeAnnotation.TimeUnit.MICROS);
            case DECIMAL -> LogicalTypeAnnotation.decimalType(type.scale(), type.precision());
            default -> null;
        };
        if (annotation != null) {
            return builder.as(annotation).named(name);
        }
        return builder.named(name);
    }
}
