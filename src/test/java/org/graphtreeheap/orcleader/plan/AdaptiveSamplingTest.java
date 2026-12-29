package org.graphtreeheap.orcleader.plan;

import org.graphtreeheap.orcleader.corpus.SampleSpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import static org.junit.jupiter.api.Assertions.*;

class AdaptiveSamplingTest {
    @TempDir Path temp;

    @Test void wideRowsReduceTheSampleWithoutLosingItsRegionsOrTail() throws Exception {
        Path input = temp.resolve("wide.csv");
        Files.writeString(input, "value\n" + ("x".repeat(1024) + "\n").repeat(10000));
        var sample = OrcSampling.read(input, 10000, new SampleSpec(4096, 4), 1 << 20, null);
        assertTrue(sample.table().rowCount() < 4096);
        assertEquals(4, sample.table().sampleWindows().size());
        assertTrue(sample.table().columns().stream().mapToLong(c -> c.retainedBytes()).sum() <= 1 << 20);
        var windows = sample.table().sampleWindows();
        assertEquals(10000, windows.get(windows.size() - 1).sourceRowStart() + windows.get(windows.size() - 1).rows());
        var repeat = OrcSampling.read(input, 10000, new SampleSpec(4096, 4), 1 << 20, null);
        assertEquals(sample.table().sampleWindows(), repeat.table().sampleWindows());
        assertEquals(sample.table().columns(), repeat.table().columns());
    }

    @Test void requestedCompleteInputBecomesAnHonestPartialSampleWhenBytesDoNotFit() throws Exception {
        Path input = temp.resolve("partial.csv");
        Files.writeString(input, "value\n" + ("x".repeat(512) + "\n").repeat(1000));
        var sample = OrcSampling.read(input, 1000, new SampleSpec(1000, 4), 128 << 10, null);
        assertTrue(sample.table().rowCount() < 1000);
        assertEquals(1000, sample.regions().stream().mapToLong(OrcSampling.Region::rows).sum());
        assertEquals(sample.regions().size(), sample.table().sampleWindows().size());
    }

    @Test void equalWidthValuesStillSplitAtAChangeInRepetition() throws Exception {
        Path input = temp.resolve("repetition.csv"); var text = new StringBuilder("value\n");
        for (int i = 0; i < 10000; i++) text.append(i < 3700 ? "x".repeat(64) : String.format(java.util.Locale.ROOT, "%064x", i)).append('\n');
        Files.writeString(input, text);
        var sample = OrcSampling.read(input, 10000, new SampleSpec(1024, 2), 1 << 20, null);
        assertEquals(2, sample.regions().size());
        long boundary = sample.regions().get(1).start();
        assertTrue(boundary >= 3072 && boundary <= 4608, "repetition boundary: " + boundary);
    }
}
