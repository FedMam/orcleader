package org.graphtreeheap.orcleader.bench;

import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.orc.OrcFile;
import org.apache.orc.OrcProto;
import org.apache.orc.impl.PhysicalFsWriter;
import org.apache.orc.impl.StreamName;
import org.apache.orc.impl.writer.WriterEncryptionVariant;
import java.io.IOException;

/** Normalizes signed sub-millisecond statistics emitted by ORC 2.3.1 for pre-epoch values. */
final class OrcPhysicalWriter extends PhysicalFsWriter {
    OrcPhysicalWriter(FSDataOutputStream stream, OrcFile.WriterOptions options) throws IOException {
        super(stream, options, new WriterEncryptionVariant[0]);
    }

    @Override public void writeStatistics(StreamName name, OrcProto.ColumnStatistics.Builder statistics) {
        normalize(statistics);
        super.writeStatistics(name, statistics);
    }

    @Override public void writeIndex(StreamName name, OrcProto.RowIndex.Builder index) throws IOException {
        for (int i = 0; i < index.getEntryCount(); i++) {
            normalize(index.getEntryBuilder(i).getStatisticsBuilder());
        }
        super.writeIndex(name, index);
    }

    private static void normalize(OrcProto.ColumnStatistics.Builder statistics) {
        if (!statistics.hasTimestampStatistics()) return;
        var timestamps = statistics.getTimestampStatisticsBuilder();
        // ORC stores the sub-millisecond remainder plus one; zero/negative means
        // a negative remainder. Borrow one millisecond to make it canonical.
        if (timestamps.hasMinimumUtc() && timestamps.hasMinimumNanos() && timestamps.getMinimumNanos() <= 0) {
            timestamps.setMinimumUtc(timestamps.getMinimumUtc() - 1);
            timestamps.setMinimumNanos(timestamps.getMinimumNanos() + 1_000_000);
        }
        if (timestamps.hasMaximumUtc() && timestamps.hasMaximumNanos() && timestamps.getMaximumNanos() <= 0) {
            timestamps.setMaximumUtc(timestamps.getMaximumUtc() - 1);
            timestamps.setMaximumNanos(timestamps.getMaximumNanos() + 1_000_000);
        }
    }
}
