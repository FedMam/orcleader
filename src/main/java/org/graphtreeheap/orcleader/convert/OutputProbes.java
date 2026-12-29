package org.graphtreeheap.orcleader.convert;

import org.apache.orc.TypeDescription;
import org.apache.parquet.schema.MessageType;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.plan.*;
import org.graphtreeheap.orcleader.table.Table;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;

/** Production admission and receipt generation shared by planners and conversion, without publishing probes. */
public final class OutputProbes {
    // Fixed high-entropy SHA-sized value: avoids a circular dependency on the plan containing this estimate.
    public static final String PLAN_SHA = "9f4bca728e163df0506c28a37b9d1e4fbb61a90318f2c56ad47208e1c35b7a60";
    private OutputProbes() { }
    public record ParquetTarget(MessageType schema, Map<String, String> metadata) {
        public ParquetProbe write(Path file, Table table, List<ParquetCandidate> choices, ParquetLayout layout, long budget) throws IOException {
            try {
                try (var writer = new RowGroupStream(file, schema, choices, layout, metadata)) {
                    for (int start = 0; start < table.rowCount(); start += layout.rowGroupRows()) {
                        int from = start, end = Math.min(start + layout.rowGroupRows(), table.rowCount());
                        writer.group(Table.of(table.columns().stream().map(c -> c.slice(from, end)).toList()));
                    }
                    writer.finish();
                }
                if (!OracleInput.read(file, null, table.rowCount(), budget).columns().equals(table.columns())) throw new IOException("production Parquet probe values differ");
                return ParquetProbe.inspect(file);
            } finally { Files.deleteIfExists(file); }
        }
    }
    public static ParquetTarget parquet(Path input, ParquetPlan plan, Path csvSchema) throws IOException {
        var d = ConversionOptions.defaults();
        OutputLimits.parquet(plan, d);
        var schema = ConversionSchema.admit(input, plan, new ConversionOptions(d.maxGroupBytes(), d.maxDecodeGroupBytes(), d.maxColumnChunks(), csvSchema));
        return new ParquetTarget(schema.parquet(), ParquetConversion.metadata(schema, PLAN_SHA, plan,
                plan.selected().columns().stream().map(ParquetPlan.ColumnPlan::selected).toList()));
    }
    public record OrcTarget(TypeDescription schema, Map<String, byte[]> metadata, long stripeRowCap) {
        public OrcTarget(TypeDescription schema, Map<String, byte[]> metadata) { this(schema, metadata, Long.MAX_VALUE); }
    }
    public static OrcTarget orc(Path input, OrcPlan plan, OrcConfiguration choice, Path csvSchema) throws IOException {
        var d = ConversionOptions.defaults();
        OutputLimits.orc(plan.schema().size(), choice, d);
        var schema = OrcConversionSchema.admit(input, plan, new ConversionOptions(d.maxGroupBytes(), d.maxDecodeGroupBytes(), d.maxColumnChunks(), csvSchema));
        return new OrcTarget(schema.schema(), OrcConversion.metadata(schema, plan, PLAN_SHA, choice), plan.stripeRowCap());
    }
}
