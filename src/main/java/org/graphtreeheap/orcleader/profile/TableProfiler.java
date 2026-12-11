package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.metadata.FileMetadata;
import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.Table;

import java.util.ArrayList;
import java.util.List;

/** Profiles a sampled table and attaches cross-column hints. */
public final class TableProfiler {

    private final ProfilerConfig config;

    public TableProfiler(ProfilerConfig config) {
        this.config = config;
    }

    public TableProfile profile(Table table, FileMetadata metadata) {
        int exactLimit = config.exactDistinctLimit(table.columns().size());
        ColumnProfiler profiler = new ColumnProfiler(
                config.topK(), config.windowSize(), exactLimit);
        List<ColumnProfile> profiles = new ArrayList<>(table.columns().size());
        for (Column column : table.columns()) {
            profiles.add(profiler.profile(column, table.windowStarts()));
        }
        return new TableProfile(
                metadata,
                table.rowCount(),
                table.sourceRowCount(),
                profiles,
                CrossColumnAnalyzer.analyze(table, profiles),
                table.windowStarts(), table.sampleWindows(), java.util.Map.of());
    }
}
