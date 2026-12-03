package org.graphtreeheap.orcleader.bench;

import org.apache.parquet.hadoop.metadata.CompressionCodecName;

import java.util.Locale;

/**
 * A codec plus an optional explicit compression level. Level is part of the
 * candidate identity because ZSTD(1) and ZSTD(19) are different trade-offs.
 */
public record CodecSpec(CompressionCodecName codec, int level) {

    public static CodecSpec parse(String text) {
        String value = text.trim();
        int colon = value.indexOf(':');
        String name = colon < 0 ? value : value.substring(0, colon);
        int level = colon < 0 ? -1 : Integer.parseInt(value.substring(colon + 1));
        CompressionCodecName codec;
        try {
            codec = CompressionCodecName.valueOf(name.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("unknown Parquet codec: " + name
                    + " (known: UNCOMPRESSED, SNAPPY, GZIP, ZSTD, LZ4_RAW, BROTLI)", e);
        }
        return new CodecSpec(codec, level);
    }

    public String label() {
        return level >= 0 ? codec.name() + ":" + level : codec.name();
    }

    @Override
    public String toString() {
        return label();
    }
}
