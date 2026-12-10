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
    void sampleWindowsDoNotCreateArtificialAdjacency() {
        ColumnProfile numbers = profiler.profile(Column.ints("id", ColumnType.int32(),
                new int[]{1, 2, 1_000, 1_001}, new BitSet()), java.util.List.of(0, 2));
        assertEquals(2, numbers.numericStats().deltaCount());
        assertEquals("1", numbers.numericStats().deltaMax());
        assertEquals(2, numbers.sortedness().comparisons());
        assertEquals(2, numbers.sortedness().longestIncreasingRun());

        Column constant = Column.ints("constant", ColumnType.int32(),
                new int[]{7, 7, 7, 7}, new BitSet());
        assertEquals(2, profiler.profile(constant, java.util.List.of(0, 2)).runLengths().runs());
        assertEquals(2, profiler.profile(constant, java.util.List.of(0, 2)).runLengths().maxRunLength());
        BitSet nulls = new BitSet();
        nulls.set(0, 4);
        assertEquals(2, profiler.profile(Column.ints("null", ColumnType.int32(), new int[4], nulls),
                java.util.List.of(0, 2)).runLengths().runs());

        byte[][] values = java.util.stream.Stream.of("aa0", "aa1", "zz0", "zz1")
                .map(value -> value.getBytes(StandardCharsets.UTF_8)).toArray(byte[][]::new);
        assertEquals(2.0, profiler.profile(Column.binaries("text", ColumnType.string(), values, new BitSet()),
                java.util.List.of(0, 2)).stringStats().avgAdjacentCommonPrefix());
    }

    @Test
    void respectsSmallAndZeroSharesOfTheExactBudget() {
        ProfilerConfig config = new ProfilerConfig(1, 1, 1, 1);
        assertEquals(1, config.exactDistinctLimit(1));
        assertEquals(0, config.exactDistinctLimit(2));
        Column column = Column.ints("id", ColumnType.int32(), new int[]{1, 2, 4}, new BitSet());
        ColumnProfile profile = new ColumnProfiler(1, 1, 0).profile(column);
        assertFalse(profile.distinctExact());
        assertFalse(profile.numericStats().deltaEntropyExact());
        assertFalse(new ColumnProfiler(1, 1, 1).profile(column).distinctExact());
    }

    @Test
    void signedZeroDeltaIsNumericallyZero() {
        NumericStats stats = profiler.profile(Column.doubles("zero", ColumnType.doubleType(),
                new double[]{0.0, -0.0}, new BitSet())).numericStats();
        assertEquals(1.0, stats.deltaZeroRatio());
        assertEquals(0.0, stats.deltaNegativeRatio());
        assertEquals(0.0, stats.deltaPositiveRatio());
    }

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
    void nanDoesNotPoisonMinMaxAndAllNanIsUnknown() {
        double[] mixed = {Double.NaN, 1.5, -2.0, Double.NaN, 3.0};
        ColumnProfile profile = profiler.profile(
                Column.doubles("d", ColumnType.doubleType(), mixed, new BitSet()));
        assertEquals("-2.0", profile.min());
        assertEquals("3.0", profile.max());
        // Only 1.5 -> -2.0 is an ordered pair; the NaN transitions are unordered.
        assertEquals(Order.DECREASING, profile.sortedness().order());
        assertEquals(3, profile.sortedness().unordered());

        double[] allNan = new double[10];
        java.util.Arrays.fill(allNan, Double.NaN);
        ColumnProfile nanProfile = profiler.profile(
                Column.doubles("nan", ColumnType.doubleType(), allNan, new BitSet()));
        assertEquals(Order.UNKNOWN, nanProfile.sortedness().order());
        assertEquals(0, nanProfile.sortedness().comparisons());
        assertNull(nanProfile.min());
        assertNull(nanProfile.max());
        assertEquals(1, nanProfile.distinctCount());
    }

    @Test
    void formatsDatesAndTimestampsAsIso() {
        ColumnProfile dates = profiler.profile(Column.ints(
                "d", ColumnType.date(), new int[]{0, 1, 2}, new BitSet()));
        assertEquals("1970-01-01", dates.min());
        assertEquals("1970-01-03", dates.max());
        assertEquals("1970-01-01", dates.numericStats().min());

        ColumnProfile millis = profiler.profile(Column.longs(
                "ms", ColumnType.timestampMillis(), new long[]{0L, 1_000L}, new BitSet()));
        assertEquals("1970-01-01T00:00:00Z", millis.min());
        assertEquals("1970-01-01T00:00:01Z", millis.max());

        ColumnProfile micros = profiler.profile(Column.longs(
                "us", ColumnType.timestampMicros(), new long[]{0L, 1_500L}, new BitSet()));
        assertEquals("1970-01-01T00:00:00Z", micros.min());
        assertEquals("1970-01-01T00:00:00.001500Z", micros.max());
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
