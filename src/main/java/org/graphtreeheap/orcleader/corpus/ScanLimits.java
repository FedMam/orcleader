package org.graphtreeheap.orcleader.corpus;

import org.graphtreeheap.orcleader.table.Table;
import java.io.IOException;

/** Optional limits on the total rows and accounted column payload of a decoded stream. */
public record ScanLimits(long maxRows, long maxPayloadBytes) {
    public ScanLimits {
        if (maxRows < 1 || maxPayloadBytes < 1) throw new IllegalArgumentException("invalid scan limits");
    }

    public static ScanLimits unbounded() { return new ScanLimits(Long.MAX_VALUE, Long.MAX_VALUE); }

    Budget budget() { return new Budget(); }

    final class Budget {
        private long rows;
        private long bytes;
        private int columns = -1;

        void add(long addedRows, long addedPayload, int columnCount) throws IOException {
            long header = columns < 0 ? 64L * columnCount : 0;
            if (columns >= 0 && columns != columnCount) throw new IOException("scan schema changed");
            if (addedRows > maxRows - rows || header > maxPayloadBytes - bytes
                    || addedPayload > maxPayloadBytes - bytes - header) {
                throw new IOException("scan row/payload budget exceeded");
            }
            rows += addedRows;
            bytes += header + addedPayload;
            columns = columnCount;
        }

        void accept(Table batch) throws IOException {
            long payload = 0;
            for (var column : batch.columns()) payload = Math.addExact(payload, column.payloadBytes());
            add(batch.rowCount(), payload, batch.columns().size());
        }
    }
}
