package org.graphtreeheap.orcleader.corpus;

import org.graphtreeheap.orcleader.table.Table;
import java.io.IOException;

/** Receives a bounded decoded batch; retaining it is the caller's responsibility. */
@FunctionalInterface
public interface TableConsumer {
    void accept(Table batch) throws IOException;
}
