package org.graphtreeheap.orcleader.plan;

import java.io.IOException;

/** A separately located production probe, excluded from the fitted estimate. */
public record ForecastCheck(int region, long sourceStart, int rows, long predictedBytes, long actualBytes) {
    public double relativeError() { return Math.abs((double) predictedBytes - actualBytes) / Math.max(1, actualBytes); }
    void validate(long sourceRows) throws IOException {
        if (region < 0 || sourceStart < 0 || rows < 1 || sourceStart > sourceRows - rows || predictedBytes < 0 || actualBytes < 1) {
            throw new IOException("invalid independent forecast check");
        }
    }
}
