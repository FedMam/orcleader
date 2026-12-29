package org.graphtreeheap.orcleader.plan;

import org.graphtreeheap.orcleader.bench.WriteLayout;
import java.util.List;

public record ParquetLayout(int rowGroupRows, int pageBytes, int dictionaryBytes) {
    public ParquetLayout {
        if (rowGroupRows < 1 || pageBytes < 64 || dictionaryBytes < 64) throw new IllegalArgumentException("invalid Parquet layout");
    }
    public WriteLayout writerLayout() { return new WriteLayout(rowGroupRows, pageBytes, dictionaryBytes, 65536, 4096, 1000); }
    public String id() { return "rg" + rowGroupRows + "-p" + pageBytes + "-d" + dictionaryBytes; }
    public static List<ParquetLayout> defaults() {
        return List.of(new ParquetLayout(1024, 4096, 4096), new ParquetLayout(4096, 16384, 16384),
                new ParquetLayout(16384, 262144, 1048576));
    }
}
