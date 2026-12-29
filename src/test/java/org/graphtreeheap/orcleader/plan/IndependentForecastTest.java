package org.graphtreeheap.orcleader.plan;

import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.graphtreeheap.orcleader.bench.*;
import org.graphtreeheap.orcleader.convert.*;
import org.graphtreeheap.orcleader.corpus.SampleSpec;
import org.graphtreeheap.orcleader.table.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class IndependentForecastTest {
    @TempDir Path temp;

    @Test void cheapRegionStartsDoNotRepresentTheWholeRegionAndChecksStaySeparate() throws Exception {
        int n = 65536; byte[][] values = new byte[n][]; var random = new Random(91);
        for (int i = 0; i < n; i++) {
            values[i] = new byte[64]; if (i % 16384 >= 1024) random.nextBytes(values[i]);
        }
        Path input = temp.resolve("mixed.parquet");
        TableFileWriter.parquet(input, Table.of(List.of(Column.binaries("value", ColumnType.binary(), values, new BitSet()))),
                List.of(new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.ZSTD, 3)), new WriteLayout(4096, 4096, 4096, 65536, 4096, 1000));
        var d = PlannerConfig.defaults(temp.resolve("tmp"));
        var config = new PlannerConfig(new SampleSpec(1024, 4), 8 << 20, List.of(new ParquetLayout(128, 4096, 4096)),
                d.codecs(), 4, 128, 120000, false, null, d.tempDir());
        var plan = new ParquetPlanner(config).run(input, null);
        assertTrue(plan.outputForecast().windows().size() > 4);
        assertFalse(plan.outputForecast().checks().isEmpty());
        for (var check : plan.outputForecast().checks()) for (var fitted : plan.outputForecast().windows()) {
            assertFalse(check.sourceStart() < fitted.sourceRowStart() + fitted.rows()
                    && fitted.sourceRowStart() < check.sourceStart() + check.rows(), "validation leaked into fitted probes");
        }
        Path saved = temp.resolve("plan.json"); PlanIO.write(plan, saved);
        assertEquals(plan, PlanIO.read(saved));
        var report = ParquetConversion.convert(saved, null, temp.resolve("out.parquet"), ConversionOptions.defaults());
        assertTrue((double) report.toMap().get("predictionRelativeError") <= .20);
        var json = PlanIO.readJson(saved);
        ((com.fasterxml.jackson.databind.node.ObjectNode) json.path("outputForecast").path("checks").get(0)).put("sourceStart", n);
        Files.writeString(saved, json.toString());
        assertThrows(java.io.IOException.class, () -> PlanIO.read(saved));
    }

    @Test void smallSearchBudgetReachesEveryLayoutAndEveryColumnIncludingZstd() throws Exception {
        int[] values = new int[2048]; Arrays.setAll(values, i -> i % 8);
        var table = Table.of(List.of(Column.ints("a", ColumnType.int32(), values, new BitSet()), Column.ints("b", ColumnType.int32(), values, new BitSet())));
        Path input = temp.resolve("two.parquet");
        TableFileWriter.parquet(input, table, Collections.nCopies(2, new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.UNCOMPRESSED, -1)),
                new WriteLayout(4096, 4096, 4096, 65536, 4096, 1000));
        var d = PlannerConfig.defaults(temp.resolve("tmp"));
        var config = new PlannerConfig(d.sample(), d.maxSampleBytes(), d.layouts(), d.codecs(), 4, 12, 120000, false, null, d.tempDir());
        var plan = new ParquetPlanner(config).run(input, null);
        assertEquals(12, plan.search().attemptedAlternatives()); assertFalse(plan.search().columnSearchComplete());
        for (var layout : plan.layouts()) for (var column : layout.columns()) {
            assertTrue(column.alternatives().stream().anyMatch(a -> a.status().equals("ok") && a.candidate().codec() == CompressionCodecName.ZSTD));
        }
    }

    @Test void completeAuxiliarySampleMeasuresEveryGroupInsteadOfOnlyItsPrefix() throws Exception {
        int n = 12288; byte[][] values = new byte[n][]; var random = new Random(819);
        for (int i = 0; i < n; i++) { values[i] = new byte[64]; if (i >= 1024) random.nextBytes(values[i]); }
        Path input = temp.resolve("auxiliary.parquet");
        TableFileWriter.parquet(input, Table.of(List.of(Column.binaries("value", ColumnType.binary(), values, new BitSet()))),
                List.of(new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.SNAPPY, -1)), new WriteLayout(4096, 4096, 4096, 65536, 4096, 1000));
        var d = PlannerConfig.defaults(temp.resolve("tmp"));
        var config = new PlannerConfig(new SampleSpec(4096, 4), 8 << 20, List.of(new ParquetLayout(128, 4096, 4096)), d.codecs(), 4, 128, 120000, false, null, d.tempDir());
        var plan = new ParquetPlanner(config).run(input, null);
        assertFalse(plan.sampling().completeInput()); assertTrue(plan.outputForecast().completeInputMeasured());
        Path saved = temp.resolve("auxiliary.json"); PlanIO.write(plan, saved);
        var actual = ParquetConversion.convert(saved, null, temp.resolve("auxiliary-out.parquet"), ConversionOptions.defaults());
        assertEquals(plan.outputForecast().totalBytes(), actual.fileBytes());
    }

    @Test void unobservedLargeStripeCannotWinByAnOptimisticShortPrefixEstimate() throws Exception {
        int n = 131072; int[] ids = new int[n]; byte[][] strings = new byte[n][]; BitSet nulls = new BitSet();
        for (int i = 0; i < n; i++) {
            ids[i] = i / 29;
            if (i % 19 == 0) nulls.set(i); else strings[i] = ("route/" + (i / 257 % 113)).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        }
        Path input = temp.resolve("stripe-growth.parquet");
        var table = Table.of(List.of(Column.ints("id", ColumnType.int32(), ids, new BitSet()), Column.binaries("text", ColumnType.string(), strings, nulls)));
        TableFileWriter.parquet(input, table, Collections.nCopies(2, new ParquetCandidate(Encoding.PLAIN, CompressionCodecName.SNAPPY, -1)),
                new WriteLayout(4096, 4096, 4096, 65536, 4096, 1000));
        var plan = new OrcPlanner(PlannerConfig.defaults(temp.resolve("tmp"))).run(input);
        assertEquals(plan.stripeCoverage().get("totalRegions"), plan.stripeCoverage().get("observedRegions"));
        Path saved = temp.resolve("stripe-growth.json"); OrcPlanIO.write(plan, saved);
        var actual = OrcConversion.convert(saved, null, temp.resolve("stripe-growth.orc"), ConversionOptions.defaults());
        assertTrue((double) actual.get("predictionRelativeError") <= .20, actual.toString());
    }
}
