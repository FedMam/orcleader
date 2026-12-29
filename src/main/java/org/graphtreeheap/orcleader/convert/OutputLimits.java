package org.graphtreeheap.orcleader.convert;

import org.graphtreeheap.orcleader.plan.*;
import java.io.IOException;

final class OutputLimits {
    private OutputLimits() { }
    static void parquet(ParquetPlan plan, ConversionOptions options) throws IOException {
        var layout = plan.selected().layout();
        long groups = (plan.source().rows() - 1) / layout.rowGroupRows() + 1;
        long minimum = 64L * plan.schema().size() + Math.min(plan.source().rows(), layout.rowGroupRows()) * 16L * plan.schema().size();
        if (groups > options.maxColumnChunks() / plan.schema().size()) throw new IOException("output exceeds --max-column-chunks; footer cardinality limit");
        if (minimum > options.maxGroupBytes() || layout.pageBytes() > options.maxGroupBytes() || layout.dictionaryBytes() > options.maxGroupBytes()) throw new IOException("planned row group cannot fit --max-group-bytes");
    }
    static void orc(int width, OrcConfiguration choice, ConversionOptions options) throws IOException {
        if (80L * width > options.maxGroupBytes() || choice.stripeBytes() > options.maxGroupBytes()
                || (long) width * choice.compressionBlockBytes() > options.maxGroupBytes()) throw new IOException("ORC writer settings exceed --max-group-bytes");
    }
}
