package org.graphtreeheap.orcleader.bench;

import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;

/** An ORC candidate: ORC chooses the encoding adaptively, so only these knobs remain. */
public record OrcCandidate(CompressionKind codec,
                           OrcFile.EncodingStrategy encodingStrategy,
                           OrcFile.CompressionStrategy compressionStrategy) {

    public String label() {
        return codec.name() + "/" + encodingStrategy + "+" + compressionStrategy;
    }

    @Override
    public String toString() {
        return label();
    }
}
