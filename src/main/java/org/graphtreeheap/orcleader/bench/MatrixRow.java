package org.graphtreeheap.orcleader.bench;

/**
 * One cell of the ground-truth matrix: one contiguous sample window of one column written with one candidate.
 *
 * @param fileBytes      exact bytes of the written file (counting stream)
 * @param uncompressedColumnChunkBytes   uncompressed column chunk bytes, or -1 when unavailable
 * @param compressedColumnChunkBytes compressed column chunk bytes, or -1 when unavailable
 * @param actualEncodings encodings Parquet actually emitted (dictionary can fall back)
 * @param status         "ok", "unverified" or "error: ..."
 */
public record MatrixRow(String corpus,
                        String column,
                        String columnType,
                        String format,
                        String encoding,
                        String codec,
                        int level,
                        long rows,
                        long sourceRows,
                        long fileBytes,
                        long uncompressedColumnChunkBytes,
                        long compressedColumnChunkBytes,
                        long writeNanos,
                        long readNanos,
                        boolean verified,
                        String actualEncodings,
                        String status,
                        int sampleWindow) {

    public boolean ok() {
        return "ok".equals(status) || "unverified".equals(status);
    }

    public double writeMillis() {
        return writeNanos / 1_000_000.0;
    }

    public double readMillis() {
        return readNanos / 1_000_000.0;
    }

    public String candidateLabel() {
        return level >= 0 ? codec + ":" + level : codec;
    }
}
