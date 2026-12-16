package org.graphtreeheap.orcleader.convert;

import org.graphtreeheap.orcleader.table.*;
import org.graphtreeheap.orcleader.corpus.TableConsumer;
import java.io.IOException;
import java.util.*;

/** Batches may split or span physical groups; only the planned output row count determines flushing. */
final class GroupAccumulator {
    private final int groupRows;
    private final long maxBytes;
    private final TableConsumer sink;
    private final List<Table> pieces = new ArrayList<>();
    private int rows;
    private long bytes;
    GroupAccumulator(int groupRows, long maxBytes, TableConsumer sink) { this.groupRows = groupRows; this.maxBytes = maxBytes; this.sink = sink; }
    void accept(Table batch) throws IOException {
        for (int offset = 0; offset < batch.rowCount();) {
            int take = Math.min(groupRows - rows, batch.rowCount() - offset);
            var columns = new ArrayList<Column>();
            long added = rows == 0 ? 64L * batch.columns().size() : 0;
            for (var column : batch.columns()) {
                var part = column.slice(offset, offset + take); added = Math.addExact(added, part.payloadBytes()); columns.add(part);
            }
            if (added > maxBytes - bytes) throw new IOException("output row group exceeds --max-group-bytes");
            pieces.add(Table.of(columns)); rows += take; bytes += added; offset += take;
            if (rows == groupRows) finish();
        }
    }
    void finish() throws IOException {
        if (rows == 0) return;
        var columns = new ArrayList<Column>();
        for (int c = 0; c < pieces.get(0).columns().size(); c++) {
            int index = c; columns.add(Column.concatenate(pieces.stream().map(p -> p.columns().get(index)).toList()));
        }
        sink.accept(Table.of(columns)); pieces.clear(); rows = 0; bytes = 0;
    }
}
