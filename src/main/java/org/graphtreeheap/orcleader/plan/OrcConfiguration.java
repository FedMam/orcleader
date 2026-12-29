package org.graphtreeheap.orcleader.plan;

import org.apache.orc.*;
import java.util.*;

/** One file-wide ORC choice. Integer RLE and dictionary fallback remain adaptive. */
public record OrcConfiguration(CompressionKind codec, OrcFile.EncodingStrategy encodingStrategy,
                               OrcFile.CompressionStrategy compressionStrategy, double dictionaryThreshold,
                               long stripeBytes, int compressionBlockBytes, int rowIndexStride) {
    public OrcConfiguration {
        Objects.requireNonNull(codec); Objects.requireNonNull(encodingStrategy); Objects.requireNonNull(compressionStrategy);
        if (!Double.isFinite(dictionaryThreshold) || dictionaryThreshold < 0 || dictionaryThreshold > 1
                || stripeBytes < 4096 || stripeBytes > 64L << 20 || compressionBlockBytes < 4096
                || compressionBlockBytes > 256 << 10 || rowIndexStride < 1000 || rowIndexStride > 1000000) {
            throw new IllegalArgumentException("invalid ORC configuration");
        }
    }
    public OrcConfiguration baseline() {
        return new OrcConfiguration(CompressionKind.NONE, OrcFile.EncodingStrategy.SPEED,
                OrcFile.CompressionStrategy.SPEED, 0, stripeBytes, compressionBlockBytes, rowIndexStride);
    }
    public String label() {
        return codec + "/" + encodingStrategy + "/" + compressionStrategy + "/dict=" + dictionaryThreshold
                + "/stripe=" + stripeBytes + "/block=" + compressionBlockBytes + "/index=" + rowIndexStride;
    }
    public static List<OrcConfiguration> defaults() {
        var choices = new ArrayList<OrcConfiguration>();
        for (long stripe : new long[]{65536, 262144, 1048576, 8388608}) for (CompressionKind codec : List.of(CompressionKind.NONE, CompressionKind.ZSTD)) {
            for (double threshold : new double[]{0, .8}) for (int strategy = 0; strategy < 3; strategy++) {
                choices.add(new OrcConfiguration(codec, strategy == 0 ? OrcFile.EncodingStrategy.SPEED : OrcFile.EncodingStrategy.COMPRESSION,
                        strategy == 2 ? OrcFile.CompressionStrategy.COMPRESSION : OrcFile.CompressionStrategy.SPEED,
                        threshold, stripe, stripe == 65536 ? 4096 : stripe == 262144 ? 16384 : 262144, 1000));
            }
        }
        var prioritized = new java.util.LinkedHashSet<OrcConfiguration>();
        prioritized.add(choices.get(0));
        choices.stream().filter(c -> c.codec() == CompressionKind.ZSTD && c.encodingStrategy() == OrcFile.EncodingStrategy.SPEED
                && c.compressionStrategy() == OrcFile.CompressionStrategy.SPEED && c.dictionaryThreshold() == .8).forEach(prioritized::add);
        prioritized.addAll(choices);
        return List.copyOf(prioritized);
    }
}
