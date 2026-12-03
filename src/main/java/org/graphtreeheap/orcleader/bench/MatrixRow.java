package org.graphtreeheap.orcleader.bench;

/**
 * One cell of the ground-truth matrix: one column written with one candidate.
 *
 * @param fileBytes      exact bytes of the written file (counting stream)
 * @param encodedBytes   bytes after encoding, before compression
 * @param compressedBytes bytes of the column chunk after compression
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
                        long encodedBytes,
                        long compressedBytes,
                        long writeNanos,
                        long readNanos,
                        boolean verified,
                        String actualEncodings,
                        String status) {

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
