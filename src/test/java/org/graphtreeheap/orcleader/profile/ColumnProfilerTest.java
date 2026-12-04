package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.ColumnType;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.BitSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ColumnProfilerTest {

    private final ColumnProfiler profiler = new ColumnProfiler(5, 1024, 10_000);

    @Test
    void profilesIntegersWithNullsSortednessRunsAndDeltas() {
        int[] values = {1, 2, 0, 3, 4, 4, 4, 5};
        BitSet nulls = new BitSet();
        nulls.set(2);
        Column column = Column.ints("n", ColumnType.int32(), values, nulls);

        ColumnProfile profile = profiler.profile(column);

        assertEquals(8, profile.rows());
        assertEquals(7, profile.nonNullCount());
        assertEquals(1, profile.nullCount());
        assertEquals(0.125, profile.nullRatio(), 1e-9);
        assertEquals(5, profile.distinctCount());
        assertTrue(profile.distinctExact());
        assertEquals("1", profile.min());
        assertEquals("5", profile.max());
        assertEquals("4", profile.topValues().get(0).value());
        assertEquals(3, profile.topValues().get(0).count());
        assertEquals(3.0 / 7.0, profile.top1Share(), 1e-9);
        assertEquals(Order.NON_DECREASING, profile.sortedness().order());
        assertEquals(6, profile.runLengths().runs());
        assertEquals(3, profile.runLengths().maxRunLength());
        assertEquals(8.0 / 6.0, profile.runLengths().averageRunLength(), 1e-9);

        NumericStats numeric = profile.numericStats();
        assertNotNull(numeric);
        assertEquals(6, numeric.deltaCount());
        assertEquals("0", numeric.deltaMin());
        assertEquals("1", numeric.deltaMax());
        assertEquals(4.0 / 6.0, numeric.deltaPositiveRatio(), 1e-9);
        assertEquals(2.0 / 6.0, numeric.deltaZeroRatio(), 1e-9);
        assertEquals(0.918295834, numeric.deltaEntropyBits(), 1e-6);
        assertEquals("1", numeric.topDeltas().get(0).value());
        assertEquals(4, numeric.topDeltas().get(0).count());
        assertTrue(profile.valueEntropyBits() > 1.0);
    }

    @Test
    void classifiesUuidsUrlsJsonAndEnums() {
        byte[][] uuids = new byte[100][];
        for (int i = 0; i < uuids.length; i++) {
            uuids[i] = String.format("00000000-0000-0000-0000-%012d", i)
                    .getBytes(StandardCharsets.UTF_8);
        }
        ColumnProfile uuidProfile = profiler.profile(
                Column.binaries("uuid", ColumnType.string(), uuids, new BitSet()));
        assertEquals(StringShape.UUID, uuidProfile.stringShape());
        assertEquals(36, uuidProfile.stringStats().minLength());
        assertEquals(36, uuidProfile.stringStats().maxLength());

        byte[][] urls = new byte[100][];
        for (int i = 0; i < urls.length; i++) {
            urls[i] = ("https://example.com/" + i).getBytes(StandardCharsets.UTF_8);
        }
        assertEquals(StringShape.URL, profiler.profile(
                Column.binaries("url", ColumnType.string(), urls, new BitSet())).stringShape());

        byte[][] json = new byte[100][];
        for (int i = 0; i < json.length; i++) {
            json[i] = ("{\"id\":" + i + "}").getBytes(StandardCharsets.UTF_8);
        }
        assertEquals(StringShape.JSON, profiler.profile(
                Column.binaries("json", ColumnType.string(), json, new BitSet())).stringShape());

        byte[][] enums = new byte[300][];
        String[] values = {"red", "green", "blue"};
        for (int i = 0; i < enums.length; i++) {
            enums[i] = values[i % values.length].getBytes(StandardCharsets.UTF_8);
        }
        ColumnProfile enumProfile = profiler.profile(
                Column.binaries("color", ColumnType.string(), enums, new BitSet()));
        assertEquals(StringShape.ENUM, enumProfile.stringShape());
        assertEquals(3, enumProfile.distinctCount());
        assertEquals(4.0, enumProfile.stringStats().avgLength(), 1e-9);
    }

    @Test
    void handlesFloatEdgeCases() {
        double[] values = {
                0.0, -0.0, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY,
                1.5, -2.5, 1.5
        };
        ColumnProfile profile = profiler.profile(
                Column.doubles("d", ColumnType.doubleType(), values, new BitSet()));

        NumericStats numeric = profile.numericStats();
        assertNotNull(numeric);
        assertEquals(1, numeric.nanCount());
        assertEquals(1, numeric.positiveInfinityCount());
        assertEquals(1, numeric.negativeInfinityCount());
        assertEquals(1, numeric.negativeZeroCount());
        assertEquals(2, numeric.zeroCount());
        assertEquals(1, numeric.negativeCount());
        assertEquals("-Infinity", numeric.min());
        assertEquals("Infinity", numeric.max());
        assertEquals(7, profile.distinctCount());
        assertEquals(Order.NONE, profile.sortedness().order());
        assertEquals(2, profile.sortedness().unordered());
    }

    @Test
    void allNullColumnHasNoValuesButKeepsRunInformation() {
        BitSet nulls = new BitSet();
        nulls.set(0, 10);
        ColumnProfile profile = profiler.profile(
                Column.ints("n", ColumnType.int32(), new int[10], nulls));

        assertEquals("all-null", profile.status());
        assertEquals(0, profile.distinctCount());
        assertEquals(10, profile.nullCount());
        assertEquals(1.0, profile.nullRatio(), 1e-9);
        assertNull(profile.min());
        assertNull(profile.numericStats());
        assertEquals(1, profile.runLengths().runs());
        assertEquals(10.0, profile.runLengths().averageRunLength(), 1e-9);
        assertEquals(10, profile.runLengths().maxRunLength());
    }

    @Test
    void emptyColumnIsHandled() {
        ColumnProfile profile = profiler.profile(
                Column.ints("empty", ColumnType.int32(), new int[0], new BitSet()));
        assertEquals(0, profile.rows());
        assertEquals(0, profile.runLengths().runs());
        assertEquals("all-null", profile.status());
    }

    @Test
    void fallsBackToSketchesWhenExactCardinalityBudgetIsExceeded() {
        int[] values = new int[20_000];
        for (int i = 0; i < values.length; i++) {
            values[i] = i;
        }
        ColumnProfile profile = new ColumnProfiler(5, 1024, 128).profile(
                Column.ints("id", ColumnType.int32(), values, new BitSet()));

        assertFalse(profile.distinctExact());
        assertFalse(profile.entropyExact());
        double error = Math.abs(profile.distinctCount() - 20_000) / 20_000.0;
        assertTrue(error < 0.10, "distinct estimate " + profile.distinctCount());
        assertEquals(5, profile.topValues().size());
        assertTrue(profile.valueEntropyBits() > 8.0);
        assertEquals(Order.INCREASING, profile.sortedness().order());
    }
}
