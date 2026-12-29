package org.graphtreeheap.orcleader.plan;

import org.apache.hadoop.conf.Configuration;
import org.apache.orc.*;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.schema.*;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.file.*;
import static org.junit.jupiter.api.Assertions.*;

class PlanAdmissionTest {
    @TempDir Path temp;

    @Test void diagnosticTargetsAreExplicitAndRoundTripAsDiagnostics() throws Exception {
        Path input = temp.resolve("required.parquet");
        var schema = new MessageType("original", Types.required(PrimitiveType.PrimitiveTypeName.INT32).named("id"));
        var factory = new SimpleGroupFactory(schema);
        try (var writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(input.toString())).withType(schema).build()) {
            writer.write(factory.newGroup().append("id", 1));
        }
        var plan = new OrcPlanner(PlannerConfig.defaults(temp.resolve("tmp"))).run(input);
        assertEquals("diagnostic-only", plan.applicability().status());
        Path saved = temp.resolve("plan.json"); OrcPlanIO.write(plan, saved);
        assertEquals(plan.applicability(), OrcPlanIO.read(saved).applicability());
        assertTrue(OrcPlanIO.explain(plan).contains("applicability: diagnostic-only"));
        var parquet = new ParquetPlanner(PlannerConfig.defaults(temp.resolve("tmp"))).run(input, null);
        assertEquals("convertible-with-default-budgets", parquet.applicability().status());
        PlanIO.write(parquet, saved);
        assertEquals(parquet, PlanIO.read(saved));
    }

    @Test void oversizedDecodedOrcStripesAreRejectedBeforeCandidateSearch() throws Exception {
        Path input = temp.resolve("wide.orc");
        var schema = TypeDescription.fromString("struct<value:string>");
        byte[] value = new byte[4096]; java.util.Arrays.fill(value, (byte) 'x');
        try (var writer = OrcFile.createWriter(new org.apache.hadoop.fs.Path(input.toString()),
                OrcFile.writerOptions(new Configuration()).setSchema(schema).compress(CompressionKind.ZSTD)
                        .stripeSize(64L << 20).directEncodingColumns(""))) {
            var batch = schema.createRowBatch();
            for (int base = 0; base < 40000; base += 1000) {
                batch.reset(); batch.size = 1000;
                for (int i = 0; i < batch.size; i++) ((BytesColumnVector) batch.cols[0]).setRef(i, value, 0, value.length);
                writer.addRowBatch(batch);
            }
        }
        var config = PlannerConfig.defaults(temp.resolve("absent-search"));
        assertTrue(assertThrows(IOException.class, () -> new ParquetPlanner(config).run(input, null)).getMessage().contains("decode"));
        assertTrue(assertThrows(IOException.class, () -> new OrcPlanner(config).run(input)).getMessage().contains("decode"));
        assertFalse(Files.exists(config.tempDir()));
    }
}
