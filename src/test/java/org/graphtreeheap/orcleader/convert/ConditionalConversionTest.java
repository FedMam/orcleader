package org.graphtreeheap.orcleader.convert;

import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.plan.*;
import org.graphtreeheap.orcleader.runtime.RunMetadata;
import org.graphtreeheap.orcleader.table.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class ConditionalConversionTest {
    @TempDir Path temp;

    @Test void sameFormatOptimizationKeepsTheOriginalWhenTheVerifiedCandidateIsLarger() throws Exception {
        byte[][] values = new byte[2000][]; Arrays.fill(values, new byte[256]);
        var table = Table.of(List.of(Column.binaries("value", ColumnType.binary(), values, new BitSet())));
        var d = PlannerConfig.defaults(temp.resolve("tmp"));
        var config = new PlannerConfig(d.sample(), d.maxSampleBytes(), d.layouts(), d.codecs(), 4, 0, 120000, false, null, d.tempDir());
        for (String fmt : List.of("parquet", "orc")) {
            Path input = temp.resolve("source." + fmt), saved = temp.resolve(fmt + ".json"), out = temp.resolve("out." + fmt);
            if (fmt.equals("parquet")) {
                TableFileWriter.parquet(input, table, List.of(new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.ZSTD, 3)),
                        new WriteLayout(4096, 4096, 4096, 65536, 4096, 1000));
                PlanIO.write(new ParquetPlanner(config).run(input, null), saved);
            } else {
                var choice = OrcConfiguration.defaults().stream().filter(c -> c.codec() == org.apache.orc.CompressionKind.ZSTD).findFirst().orElseThrow();
                try (var writer = new OrcStream(input, org.apache.orc.TypeDescription.fromString("struct<value:binary>"), choice, Map.of())) { writer.accept(table); }
                OrcPlanIO.write(new OrcPlanner(config).run(input), saved);
            }
            var before = RunMetadata.source(input);
            var report = ConditionalConversion.convert(saved, null, out, ConversionOptions.defaults());
            assertEquals("kept-source", report.get("status")); assertEquals(false, report.get("outputPublished"));
            assertFalse(Files.exists(out)); assertEquals(before, RunMetadata.source(input));
        }
    }

    @Test void smallerVerifiedCandidateIsPublishedAndNeverReplacesAnExistingOutput() throws Exception {
        int[] values = new int[8192]; var table = Table.of(List.of(Column.ints("id", ColumnType.int32(), values, new BitSet())));
        Path input = temp.resolve("uncompressed.parquet"), saved = temp.resolve("plan.json"), out = temp.resolve("out.parquet");
        TableFileWriter.parquet(input, table, List.of(new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1)),
                new WriteLayout(8192, 4096, 4096, 65536, 4096, 1000));
        PlanIO.write(new ParquetPlanner(PlannerConfig.defaults(temp.resolve("tmp"))).run(input, null), saved);
        var report = ConditionalConversion.convert(saved, null, out, ConversionOptions.defaults());
        assertEquals(true, report.get("outputPublished")); assertTrue(Files.size(out) < Files.size(input));
        assertThrows(java.io.IOException.class, () -> ConditionalConversion.convert(saved, null, out, ConversionOptions.defaults()));
    }
}
