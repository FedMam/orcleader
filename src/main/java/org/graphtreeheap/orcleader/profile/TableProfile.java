package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.metadata.FileMetadata;

import java.util.List;

/**
 * Everything {@code orcleader analyze} knows about one file: footer metadata,
 * per-column profiles, and cross-column hints.
 */
public record TableProfile(
        FileMetadata metadata,
        int sampledRows,
        long sourceRows,
        List<ColumnProfile> columns,
        CrossColumnStats crossColumn,
        List<Integer> windowStarts,
        List<org.graphtreeheap.orcleader.table.SampleWindow> sampleWindows,
        java.util.Map<String, Object> fullScan) {

    public TableProfile {
        columns = List.copyOf(columns);
        windowStarts = List.copyOf(windowStarts);
        sampleWindows = List.copyOf(sampleWindows);
        fullScan = java.util.Map.copyOf(fullScan);
    }

    public ColumnProfile column(String name) {
        for (ColumnProfile column : columns) {
            if (column.name().equals(name)) {
                return column;
            }
        }
        return null;
    }
}
