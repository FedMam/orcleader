package org.graphtreeheap.orcleader.bench;

import org.apache.parquet.hadoop.metadata.CompressionCodecName;

/** A Parquet candidate: one encoding, one codec, and optionally an explicit level. */
public record ParquetCandidate(org.apache.parquet.column.Encoding encoding,
                               CompressionCodecName codec,
                               int level) {

    public String encodingName() {
        return encoding.name();
    }

    public String codecName() {
        return codec.name();
    }

    public String label() {
        return level >= 0 ? codec.name() + ":" + level : codec.name();
    }

    @Override
    public String toString() {
        return encoding.name() + "/" + label();
    }
}
