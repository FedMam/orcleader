package org.graphtreeheap.orcleader.bench;

import java.nio.file.Path;

/** Exact bytes and timing for one written ORC candidate. */
public record OrcWriteResult(Path file, long bytes, long writeNanos) {
}
