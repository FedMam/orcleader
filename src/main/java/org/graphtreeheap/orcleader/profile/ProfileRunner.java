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
        return run(input, false, 1_000_000, 32L * 1024 * 1024);
    }

    public TableProfile run(Path input, boolean fullScan, int maxEntries, long maxKeyBytes) throws IOException {
        Table table = CorpusIO.read(input, config.sample(), config.columns(), config.csvOptions());
        FileMetadata metadata = MetadataReader.read(input, table, config.columns());
        var properties = new java.util.LinkedHashMap<>(metadata.properties());
        properties.put("orcleader.source.modifiedMillis", Long.toString(java.nio.file.Files.getLastModifiedTime(input).toMillis()));
        if (fullScan) properties.put("orcleader.source.sha256",
                org.graphtreeheap.orcleader.runtime.RunMetadata.source(input).get("sha256").toString());
        properties.put("orcleader.sample.maxRows", Integer.toString(config.sample().maxRows()));
        properties.put("orcleader.sample.windows", Integer.toString(config.sample().windows()));
        properties.put("orcleader.sample.csvOptions", String.valueOf(config.csvOptions() == null
                ? org.graphtreeheap.orcleader.corpus.CsvOptions.forPath(input) : config.csvOptions()));
        properties.put("orcleader.sample.profiler", config.profiler().toString());
        properties.put("orcleader.sample.reader", "contiguous-windows-v1; parquet selected row group limit 134217728 bytes");
        metadata = new FileMetadata(metadata.path(), metadata.format(), metadata.fileBytes(), metadata.rowCount(),
                metadata.rowCountExact(), metadata.rowGroups(), metadata.compression(), metadata.createdBy(),
                metadata.writerVersion(), properties, metadata.columns());
        TableProfile profile = new TableProfiler(config.profiler()).profile(table, metadata);
        if (!fullScan) return profile;
        return new TableProfile(metadata, profile.sampledRows(), profile.sourceRows(), profile.columns(),
                profile.crossColumn(), profile.windowStarts(), profile.sampleWindows(),
                FullScanProfiler.scan(input, config.columns(), config.csvOptions(), maxEntries, maxKeyBytes));
    }
}
