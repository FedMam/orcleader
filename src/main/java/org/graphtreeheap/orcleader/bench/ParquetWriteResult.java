package org.graphtreeheap.orcleader.bench;

/** Exact bytes and timings for one written Parquet candidate. */
public record ParquetWriteResult(byte[] bytes,
                                 long encodedBytes,
                                 long compressedBytes,
                                 long writeNanos,
                                 String encodings) {
}
