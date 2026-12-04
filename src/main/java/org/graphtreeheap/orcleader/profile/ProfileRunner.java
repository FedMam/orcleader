package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.corpus.CorpusIO;
import org.graphtreeheap.orcleader.metadata.FileMetadata;
import org.graphtreeheap.orcleader.metadata.MetadataReader;
import org.graphtreeheap.orcleader.table.Table;

import java.io.IOException;
import java.nio.file.Path;

/** Reads a bounded sample, its footer metadata, and profiles every selected column. */
public final class ProfileRunner {

    private final AnalyzeConfig config;

    public ProfileRunner(AnalyzeConfig config) {
        this.config = config;
    }

    public AnalyzeConfig config() {
        return config;
    }

    public TableProfile run(Path input) throws IOException {
        Table table = CorpusIO.read(input, config.sample(), config.columns(), config.csvOptions());
        FileMetadata metadata = MetadataReader.read(input, table, config.columns());
        return new TableProfiler(config.profiler()).profile(table, metadata);
    }
}
