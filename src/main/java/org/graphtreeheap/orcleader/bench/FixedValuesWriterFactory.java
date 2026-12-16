package org.graphtreeheap.orcleader.bench;

import org.apache.parquet.column.values.ValuesWriter;
import org.apache.parquet.column.values.bytestreamsplit.ByteStreamSplitValuesWriter;
import org.apache.parquet.column.values.delta.DeltaBinaryPackingValuesWriterForInteger;
import org.apache.parquet.column.values.delta.DeltaBinaryPackingValuesWriterForLong;
import org.apache.parquet.column.values.deltalengthbytearray.DeltaLengthByteArrayValuesWriter;
import org.apache.parquet.column.values.deltastrings.DeltaByteArrayWriter;
import org.apache.parquet.column.values.dictionary.DictionaryValuesWriter;
import org.apache.parquet.column.values.fallback.FallbackValuesWriter;
import org.apache.parquet.column.values.plain.BooleanPlainValuesWriter;
import org.apache.parquet.column.values.plain.PlainValuesWriter;
import org.apache.parquet.bytes.ByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.values.factory.ValuesWriterFactory;
import org.graphtreeheap.orcleader.table.ColumnType;

/**
 * Forces the values writer of a single-column Parquet file to the candidate's
 * encoding.
 *
 * <p>Parquet's public writer builder can only toggle dictionary and
 * byte-stream-split; DELTA and dictionary fallback require a factory. This is
 * the minimal hook that makes "every feasible (encoding, codec) pair" real.
 */
public final class FixedValuesWriterFactory implements ValuesWriterFactory {

    private final Encoding encoding;
    private final ColumnType columnType;
    private final int initialSize;
    private final int pageSize;
    private final int dictionaryPageSize;
    private final ByteBufferAllocator allocator;

    public FixedValuesWriterFactory(Encoding encoding, ColumnType columnType, int initialSize,
                             int pageSize, int dictionaryPageSize, ByteBufferAllocator allocator) {
        this.encoding = encoding;
        this.columnType = columnType;
        this.initialSize = initialSize;
        this.pageSize = pageSize;
        this.dictionaryPageSize = dictionaryPageSize;
        this.allocator = allocator;
    }

    @Override
    public void initialize(ParquetProperties properties) {
        // The values are supplied explicitly by this factory.
    }

    @Override
    public ValuesWriter newValuesWriter(ColumnDescriptor path) {
        return switch (encoding) {
            case PLAIN -> plain();
            case RLE_DICTIONARY -> dictionary();
            case DELTA_BINARY_PACKED -> deltaBinaryPacked();
            case DELTA_LENGTH_BYTE_ARRAY -> new DeltaLengthByteArrayValuesWriter(initialSize, pageSize, allocator);
            case DELTA_BYTE_ARRAY -> new DeltaByteArrayWriter(initialSize, pageSize, allocator);
            case BYTE_STREAM_SPLIT -> byteStreamSplit();
            default -> throw new UnsupportedOperationException("unsupported Parquet encoding: " + encoding);
        };
    }

    private ValuesWriter plain() {
        if (columnType.kind() == ColumnType.Kind.BOOLEAN) {
            return new BooleanPlainValuesWriter();
        }
        return new PlainValuesWriter(initialSize, pageSize, allocator);
    }

    private ValuesWriter dictionary() {
        ValuesWriter dictionary = switch (physicalKind()) {
            case INT32, DATE -> new DictionaryValuesWriter.PlainIntegerDictionaryValuesWriter(
                    dictionaryPageSize, Encoding.RLE_DICTIONARY, Encoding.PLAIN, allocator);
            case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS ->
                    new DictionaryValuesWriter.PlainLongDictionaryValuesWriter(
                            dictionaryPageSize, Encoding.RLE_DICTIONARY, Encoding.PLAIN, allocator);
            case FLOAT -> new DictionaryValuesWriter.PlainFloatDictionaryValuesWriter(
                    dictionaryPageSize, Encoding.RLE_DICTIONARY, Encoding.PLAIN, allocator);
            case DOUBLE -> new DictionaryValuesWriter.PlainDoubleDictionaryValuesWriter(
                    dictionaryPageSize, Encoding.RLE_DICTIONARY, Encoding.PLAIN, allocator);
            case STRING, BINARY, DECIMAL -> new DictionaryValuesWriter.PlainBinaryDictionaryValuesWriter(
                    dictionaryPageSize, Encoding.RLE_DICTIONARY, Encoding.PLAIN, allocator);
            case BOOLEAN -> throw new UnsupportedOperationException("dictionary encoding of BOOLEAN is not legal");
        };
        return FallbackValuesWriter.of(
                (DictionaryValuesWriter) dictionary,
                new PlainValuesWriter(initialSize, pageSize, allocator));
    }

    /**
     * The physical type the writer will actually emit. Decimals are narrowed to
     * INT32/INT64 when their precision allows it, exactly as
     * {@link ParquetColumnWriter} does, so the values writer matches the schema.
     */
    private ColumnType.Kind physicalKind() {
        if (columnType.kind() == ColumnType.Kind.DECIMAL) {
            if (columnType.precision() <= 9) {
                return ColumnType.Kind.INT32;
            }
            if (columnType.precision() <= 18) {
                return ColumnType.Kind.INT64;
            }
            return ColumnType.Kind.BINARY;
        }
        return columnType.kind();
    }

    private ValuesWriter deltaBinaryPacked() {
        return switch (physicalKind()) {
            case INT32, DATE -> new DeltaBinaryPackingValuesWriterForInteger(
                    initialSize, pageSize, allocator);
            case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS ->
                    new DeltaBinaryPackingValuesWriterForLong(initialSize, pageSize, allocator);
            default -> throw new UnsupportedOperationException(
                    "DELTA_BINARY_PACKED is not legal for " + columnType);
        };
    }

    private ValuesWriter byteStreamSplit() {
        return switch (physicalKind()) {
            case FLOAT -> new ByteStreamSplitValuesWriter.FloatByteStreamSplitValuesWriter(
                    initialSize, pageSize, allocator);
            case DOUBLE -> new ByteStreamSplitValuesWriter.DoubleByteStreamSplitValuesWriter(
                    initialSize, pageSize, allocator);
            default -> throw new UnsupportedOperationException(
                    "BYTE_STREAM_SPLIT is only supported for FLOAT/DOUBLE here, not " + columnType);
        };
    }
}
