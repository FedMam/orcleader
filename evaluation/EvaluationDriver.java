package org.graphtreeheap.orcleader.convert;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.*;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.plan.*;
import org.graphtreeheap.orcleader.runtime.RunMetadata;
import org.graphtreeheap.orcleader.table.Table;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.*;

/** Evaluation-only helper: production-space oracle and explicitly named baseline writers. */
public class EvaluationDriver {
    private static final List<Map<String, Object>> trials = new ArrayList<>();
    private static long deadline;
    private static int limit;
    private static boolean truncated;

    public static void main(String[] args) throws Exception {
        String format = args[0]; Path source = Path.of(args[1]), saved = Path.of(args[2]), selected = Path.of(args[3]), root = Path.of(args[4]);
        long declared;
        boolean full = Boolean.parseBoolean(args[5]); limit = Integer.parseInt(args[6]);
        deadline = System.nanoTime() + Long.parseLong(args[7]) * 1_000_000_000L;
        var table = OracleInput.read(source, null, 150000, 128L << 20);
        var result = new TreeMap<String, Object>(); String sha = RunMetadata.source(saved).get("sha256").toString();
        Path fixed = root.resolve("fixed." + format), defaults = root.resolve("defaults." + format);
        if (format.equals("parquet")) {
            var plan = PlanIO.read(saved);
            declared = plan.layouts().size();
            for (var column : table.columns()) declared = Math.multiplyExact(declared, (long) MatrixRunner.parquetEncodings(column.type()).size() * plan.settings().codecs().size());
            var schema = ConversionSchema.admit(source, plan, ConversionOptions.defaults());
            var layout = ParquetLayout.defaults().get(0);
            writeParquet(fixed, table, schema, Collections.nCopies(table.columns().size(),
                    new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.SNAPPY, -1)), layout, schema.metadata());
            try (var reader = ParquetReader.<Group>builder(new GroupReadSupport(), new org.apache.hadoop.fs.Path(selected.toString())).build();
                 var writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(defaults.toString())).withType(schema.parquet()).withExtraMetaData(schema.metadata()).build()) {
                Group row; while ((row = reader.read()) != null) writer.write(row);
            }
            if (full) for (var candidateLayout : plan.layouts()) enumerate(plan, candidateLayout.layout(), table, schema, sha, root, new ArrayList<>());
        } else {
            var plan = OrcPlanIO.read(saved); declared = plan.candidateSpace().size(); var schema = OrcConversionSchema.admit(source, plan, ConversionOptions.defaults());
            var choice = new OrcConfiguration(CompressionKind.ZSTD, OrcFile.EncodingStrategy.SPEED, OrcFile.CompressionStrategy.SPEED, .8, 65536, 4096, 1000);
            writeOrc(fixed, table, schema, choice, schema.metadata());
            try (var reader = OrcFile.createReader(new org.apache.hadoop.fs.Path(selected.toString()),
                    OrcFile.readerOptions(new Configuration()).useUTCTimestamp(true).convertToProlepticGregorian(true));
                 var rows = reader.rows();
                 var writer = OrcFile.createWriter(new org.apache.hadoop.fs.Path(defaults.toString()),
                         OrcFile.writerOptions(new Configuration()).setSchema(schema.schema()).useUTCTimestamp(true).setProlepticGregorian(true).overwrite(false))) {
                for (var entry : schema.metadata().entrySet()) writer.addUserMetadata(entry.getKey(), ByteBuffer.wrap(entry.getValue()));
                var batch = reader.getSchema().createRowBatch(); while (rows.nextBatch(batch)) writer.addRowBatch(batch);
            }
            if (full) for (var candidate : plan.candidateSpace()) {
                if (!canMeasure()) break;
                trial(root.resolve("candidate.orc"), table, candidate.label(), () -> writeOrc(root.resolve("candidate.orc"), table, schema,
                        candidate, OrcConversion.metadata(schema, plan, sha, candidate), plan.stripeRowCap()));
            }
        }
        for (Path file : List.of(fixed, defaults)) check(file, table);
        boolean complete = full && !truncated && trials.stream().allMatch(t -> t.get("status").equals("ok")) && trials.size() == declared;
        result.put("declaredCandidates", declared); result.put("oracleComplete", complete); result.put("truncated", truncated); result.put("trials", trials);
        result.put("oracleBytes", complete ? trials.stream().mapToLong(t -> ((Number) t.get("bytes")).longValue()).min().orElseThrow() : null);
        result.put("fixedBytes", Files.size(fixed)); result.put("defaultBytes", Files.size(defaults));
        Files.writeString(root.resolve("evidence.json"), org.graphtreeheap.orcleader.report.Json.pretty(result));
    }

    private static void enumerate(ParquetPlan plan, ParquetLayout layout, Table table, ConversionSchema schema, String sha,
                                  Path root, List<ParquetCandidate> choices) throws Exception {
        if (!canMeasure()) return;
        int column = choices.size();
        if (column < table.columns().size()) {
            for (var encoding : MatrixRunner.parquetEncodings(table.columns().get(column).type())) for (var codec : plan.settings().codecs()) {
                choices.add(new ParquetCandidate(encoding, codec.codec(), codec.level()));
                enumerate(plan, layout, table, schema, sha, root, choices); choices.remove(choices.size() - 1);
                if (truncated) return;
            }
            return;
        }
        var original = plan.layouts().stream().filter(l -> l.layout().equals(layout)).findFirst().orElseThrow();
        var columns = new ArrayList<ParquetPlan.ColumnPlan>();
        for (int c = 0; c < choices.size(); c++) columns.add(new ParquetPlan.ColumnPlan(plan.schema().get(c).name(), choices.get(c), List.of()));
        var selected = new ParquetPlan.LayoutResult(original.id(), layout, "ok", "", columns, original.predicted(), original.baseline(),
                original.validation(), original.baselineValidation(), List.of());
        var proposed = new ParquetPlan(plan.schemaVersion(), plan.modelVersion(), plan.source(), plan.schema(), plan.versions(), plan.settings(),
                plan.sampling(), plan.fullScan(), plan.search(), List.of(selected), selected.id(), plan.oracleComparison());
        var metadata = ParquetConversion.metadata(schema, sha, proposed, choices);
        trial(root.resolve("candidate.parquet"), table, layout.id() + ":" + choices,
                () -> writeParquet(root.resolve("candidate.parquet"), table, schema, choices, layout, metadata));
    }
    private static boolean canMeasure() {
        if (trials.size() >= limit || System.nanoTime() >= deadline) { truncated = true; return false; }
        return true;
    }
    private interface Write { void run() throws Exception; }
    private static void trial(Path file, Table table, String configuration, Write write) throws Exception {
        var result = new TreeMap<String, Object>(); result.put("configuration", configuration);
        try { write.run(); check(file, table); result.put("status", "ok"); result.put("bytes", Files.size(file)); }
        catch (Exception e) { result.put("status", "failed"); result.put("reason", e.toString()); }
        finally { Files.deleteIfExists(file); }
        trials.add(result);
    }
    private static void check(Path file, Table expected) throws Exception {
        if (!OracleInput.read(file, null, 150000, 128L << 20).columns().equals(expected.columns())) throw new IllegalStateException("candidate/baseline changed values: " + file);
    }
    private static void writeParquet(Path file, Table table, ConversionSchema schema, List<ParquetCandidate> choices,
                                     ParquetLayout layout, Map<String, String> metadata) throws Exception {
        try (var writer = new RowGroupStream(file, schema.parquet(), choices, layout, metadata)) {
            for (int i = 0; i < table.rowCount(); i += layout.rowGroupRows()) {
                int from = i, end = Math.min(i + layout.rowGroupRows(), table.rowCount());
                writer.group(Table.of(table.columns().stream().map(c -> c.slice(from, end)).toList()));
            }
            writer.finish();
        }
    }
    private static void writeOrc(Path file, Table table, OrcConversionSchema schema, OrcConfiguration choice, Map<String, byte[]> metadata) throws Exception {
        writeOrc(file, table, schema, choice, metadata, Long.MAX_VALUE);
    }
    private static void writeOrc(Path file, Table table, OrcConversionSchema schema, OrcConfiguration choice, Map<String, byte[]> metadata, long stripeRowCap) throws Exception {
        try (var writer = new OrcStream(file, schema.schema(), choice, metadata, Integer.MAX_VALUE, 4L << 20, 64L << 20, stripeRowCap)) { writer.accept(table); }
    }
}
