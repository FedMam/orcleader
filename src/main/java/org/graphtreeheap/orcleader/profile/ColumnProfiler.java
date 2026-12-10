package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.ColumnType;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Computes {@link ColumnProfile} statistics for one sampled column.
 *
 * <p>The profiler is deliberately single-pass. It keeps a bounded frequency
 * sketch, a bounded delta sketch, and a few scalar accumulators; it never
 * materialises a sorted copy of the column (except the length distribution of
 * a string column, which is small).
 */
public final class ColumnProfiler {

    private static final int MAX_DISPLAY_LENGTH = 160;

    private final int topK;
    private final int windowSize;
    private final int exactDistinctLimit;
    private final int candidateCapacity;
    private final int entropyCapacity;

    public ColumnProfiler(int topK, int windowSize, int exactDistinctLimit) {
        if (topK < 1) {
            throw new IllegalArgumentException("topK must be positive: " + topK);
        }
        if (windowSize < 1) {
            throw new IllegalArgumentException("windowSize must be positive: " + windowSize);
        }
        if (exactDistinctLimit < 0) {
            throw new IllegalArgumentException("exactDistinctLimit must be non-negative: " + exactDistinctLimit);
        }
        this.topK = topK;
        this.windowSize = windowSize;
        this.exactDistinctLimit = exactDistinctLimit;
        this.candidateCapacity = Math.max(64, Math.min(512, topK * 16));
        this.entropyCapacity = Math.max(512, Math.min(8192, exactDistinctLimit / 2));
    }

    public ColumnProfile profile(Column column) {
        return profile(column, column.size() == 0 ? List.of() : List.of(0));
    }

    ColumnProfile profile(Column column, List<Integer> windowStarts) {
        int rows = column.size();
        int nullCount = column.nullCount();
        int nonNull = rows - nullCount;
        double nullRatio = rows == 0 ? 0.0 : (double) nullCount / rows;
        if (nonNull == 0) {
            return allNullProfile(column, rows, nullCount, nullRatio, windowStarts);
        }

        // Share the exact-entry budget between value and delta frequency maps.
        int deltaBudget = Math.min(exactDistinctLimit / 2, 4096);
        FrequencySketch values = new FrequencySketch(
                exactDistinctLimit - deltaBudget, candidateCapacity, entropyCapacity);
        SortednessAccumulator sortedness = new SortednessAccumulator(windowSize);
        RunAccumulator runs = new RunAccumulator();
        NumericAccumulator numeric = NumericAccumulator.create(
                column.type(), deltaBudget, candidateCapacity, entropyCapacity);
        StringAccumulator strings = StringAccumulator.create(column.type());

        ValueKey min = null;
        ValueKey max = null;
        ValueKey previous = null;
        int previousRow = -1;
        int nextWindow = 0;

        for (int row = 0; row < rows; row++) {
            if (nextWindow < windowStarts.size() && row == windowStarts.get(nextWindow)) {
                previous = null;
                previousRow = -1;
                sortedness.resetRuns();
                runs.breakSequence();
                if (strings != null) {
                    strings.previousBytes = null;
                }
                nextWindow++;
            }
            if (column.isNull(row)) {
                runs.add(null);
                continue;
            }
            ValueKey current = ValueKey.of(column, row);
            values.add(current);
            runs.add(current);
            if (strings != null) {
                strings.accept(current);
            }
            numeric.accept(current);

            // NaN has no place in the order, so it must not seed min/max either.
            if (min == null) {
                if (ValueComparator.compare(column.type(), current, current)
                        != ValueComparator.UNORDERED) {
                    min = current;
                }
            } else {
                int toMin = ValueComparator.compare(column.type(), current, min);
                if (toMin != ValueComparator.UNORDERED && toMin < 0) {
                    min = current;
                }
            }
            if (max == null) {
                if (ValueComparator.compare(column.type(), current, current)
                        != ValueComparator.UNORDERED) {
                    max = current;
                }
            } else {
                int toMax = ValueComparator.compare(column.type(), current, max);
                if (toMax != ValueComparator.UNORDERED && toMax > 0) {
                    max = current;
                }
            }

            if (previous != null) {
                int comparison = ValueComparator.compare(column.type(), previous, current);
                sortedness.add(comparison, previousRow, row);
                numeric.addDelta(previous, current);
            }
            previous = current;
            previousRow = row;
        }

        long distinct = values.distinctCount();
        boolean distinctExact = values.distinctExact();
        List<ValueFrequency> topValues = topValues(column.type(), values, nonNull);
        double top1Share = topValues.isEmpty() ? 0.0 : topValues.get(0).share();

        StringShape shape = strings == null ? null : strings.classify(column.type(), distinct, nonNull);
        StringStats stringStats = strings == null ? null : strings.toStats();
        NumericStats numericStats = numeric.toStats(nonNull, topK);

        return new ColumnProfile(
                column.name(),
                column.type(),
                rows,
                nonNull,
                nullCount,
                nullRatio,
                distinct,
                distinctExact,
                nonNull == 0 ? 0.0 : (double) distinct / nonNull,
                format(column.type(), min),
                format(column.type(), max),
                topValues,
                top1Share,
                values.entropyBits(),
                values.entropyExact(),
                sortedness.toStats(nonNull),
                runs.toStats(rows),
                shape,
                stringStats,
                numericStats,
                "ok");
    }

    private ColumnProfile allNullProfile(Column column, int rows, int nullCount, double nullRatio,
                                         List<Integer> windowStarts) {
        SortednessStats sortedness = new SortednessStats(
                Order.UNKNOWN, 0, 0, 0, 0, 0, 0.0, 0.0, 0.0,
                0, 0, 0, 0, windowSize, 0, 0.0, false);
        int maxRun = 0;
        for (int w = 0; w < windowStarts.size(); w++) {
            int end = w + 1 < windowStarts.size() ? windowStarts.get(w + 1) : rows;
            maxRun = Math.max(maxRun, end - windowStarts.get(w));
        }
        int runCount = windowStarts.size();
        RunLengthStats runs = new RunLengthStats(runCount, rows,
                runCount == 0 ? 0.0 : (double) rows / runCount, maxRun);
        StringShape shape = switch (column.type().kind()) {
            case STRING, BINARY -> StringShape.EMPTY;
            default -> null;
        };
        return new ColumnProfile(
                column.name(), column.type(), rows, 0, nullCount, nullRatio,
                0, true, 0.0, null, null, List.of(), 0.0, 0.0, true,
                sortedness, runs, shape, null, null, "all-null");
    }

    private List<ValueFrequency> topValues(ColumnType type, FrequencySketch sketch, int nonNull) {
        List<Map.Entry<ValueKey, Long>> entries = sketch.topK(topK);
        List<ValueFrequency> result = new ArrayList<>(entries.size());
        for (Map.Entry<ValueKey, Long> entry : entries) {
            result.add(new ValueFrequency(
                    ValueFormatter.format(type, entry.getKey(), MAX_DISPLAY_LENGTH),
                    entry.getValue(),
                    nonNull == 0 ? 0.0 : (double) entry.getValue() / nonNull));
        }
        return result;
    }

    private static String format(ColumnType type, ValueKey value) {
        return value == null ? null : ValueFormatter.format(type, value, MAX_DISPLAY_LENGTH);
    }

    private static final class SortednessAccumulator {

        private final int windowSize;
        private long comparisons;
        private long increasing;
        private long decreasing;
        private long equal;
        private long unordered;
        private long currentIncreasing;
        private long currentNonDecreasing;
        private long currentDecreasing;
        private long currentNonIncreasing;
        private long longestIncreasing;
        private long longestNonDecreasing;
        private long longestDecreasing;
        private long longestNonIncreasing;
        private long windowComparisons;
        private long windowIncreasing;

        private SortednessAccumulator(int windowSize) {
            this.windowSize = windowSize;
        }

        private void add(int comparison, int previousRow, int row) {
            if (comparison == ValueComparator.UNORDERED) {
                unordered++;
                resetRuns();
                return;
            }
            comparisons++;
            if (comparison < 0) {
                increasing++;
                currentIncreasing++;
                currentNonDecreasing++;
                currentDecreasing = 0;
                currentNonIncreasing = 0;
            } else if (comparison > 0) {
                decreasing++;
                currentDecreasing++;
                currentNonIncreasing++;
                currentIncreasing = 0;
                currentNonDecreasing = 0;
            } else {
                equal++;
                currentNonDecreasing++;
                currentNonIncreasing++;
                currentIncreasing = 0;
                currentDecreasing = 0;
            }
            longestIncreasing = Math.max(longestIncreasing, currentIncreasing);
            longestNonDecreasing = Math.max(longestNonDecreasing, currentNonDecreasing);
            longestDecreasing = Math.max(longestDecreasing, currentDecreasing);
            longestNonIncreasing = Math.max(longestNonIncreasing, currentNonIncreasing);

            if (previousRow / windowSize == row / windowSize) {
                windowComparisons++;
                if (comparison < 0) {
                    windowIncreasing++;
                }
            }
        }

        private void resetRuns() {
            currentIncreasing = 0;
            currentNonDecreasing = 0;
            currentDecreasing = 0;
            currentNonIncreasing = 0;
        }

        private SortednessStats toStats(int nonNull) {
            Order order;
            if (comparisons == 0) {
                // A single value is constant; a stream of unordered (NaN) pairs is not.
                order = nonNull > 0 && unordered == 0 ? Order.CONSTANT : Order.UNKNOWN;
            } else if (equal == comparisons) {
                order = Order.CONSTANT;
            } else if (increasing == comparisons) {
                order = Order.INCREASING;
            } else if (increasing + equal == comparisons) {
                order = Order.NON_DECREASING;
            } else if (decreasing == comparisons) {
                order = Order.DECREASING;
            } else if (decreasing + equal == comparisons) {
                order = Order.NON_INCREASING;
            } else {
                order = Order.NONE;
            }
            double increasingRatio = comparisons == 0 ? 0.0 : (double) increasing / comparisons;
            double decreasingRatio = comparisons == 0 ? 0.0 : (double) decreasing / comparisons;
            double equalRatio = comparisons == 0 ? 0.0 : (double) equal / comparisons;
            double windowIncreasingRatio = windowComparisons == 0
                    ? 0.0 : (double) windowIncreasing / windowComparisons;
            long longestInc = nonNull == 0 ? 0 : Math.max(1, longestIncreasing + 1);
            long longestNonDec = nonNull == 0 ? 0 : Math.max(1, longestNonDecreasing + 1);
            long longestDec = nonNull == 0 ? 0 : Math.max(1, longestDecreasing + 1);
            long longestNonInc = nonNull == 0 ? 0 : Math.max(1, longestNonIncreasing + 1);
            boolean locallySortedOnly = windowComparisons > 0
                    && windowIncreasingRatio >= 0.95 && increasingRatio < 0.95;
            return new SortednessStats(
                    order, comparisons, increasing, decreasing, equal, unordered,
                    increasingRatio, decreasingRatio, equalRatio,
                    longestInc, longestNonDec, longestDec, longestNonInc,
                    windowSize, windowComparisons, windowIncreasingRatio, locallySortedOnly);
        }
    }

    private static final class RunAccumulator {

        private long runs;
        private long maxRun;
        private long currentRun;
        private boolean currentIsNull;
        private ValueKey currentValue;

        private void breakSequence() {
            currentRun = 0;
        }

        private void add(ValueKey value) {
            boolean isNull = value == null;
            if (currentRun == 0) {
                start(isNull, value);
                return;
            }
            boolean same = isNull == currentIsNull && (isNull || currentValue.equals(value));
            if (same) {
                currentRun++;
                maxRun = Math.max(maxRun, currentRun);
            } else {
                start(isNull, value);
            }
        }

        private void start(boolean isNull, ValueKey value) {
            runs++;
            currentRun = 1;
            maxRun = Math.max(maxRun, currentRun);
            currentIsNull = isNull;
            currentValue = value;
        }

        private RunLengthStats toStats(int rows) {
            double average = runs == 0 ? 0.0 : (double) rows / runs;
            return new RunLengthStats(runs, rows, average, maxRun);
        }
    }

    private static final class NumericAccumulator {

        private final ColumnType type;
        private final FrequencySketch deltas;
        private final int topK;
        private long longMin = Long.MAX_VALUE;
        private long longMax = Long.MIN_VALUE;
        private BigInteger decimalMin;
        private BigInteger decimalMax;
        private double doubleMin = Double.POSITIVE_INFINITY;
        private double doubleMax = Double.NEGATIVE_INFINITY;
        private boolean hasNumericValue;
        private int bitWidth;
        private long negativeCount;
        private long zeroCount;
        private long nanCount;
        private long positiveInfinityCount;
        private long negativeInfinityCount;
        private long negativeZeroCount;
        private long deltaCount;
        private long deltaPositive;
        private long deltaNegative;
        private long deltaZero;
        private double deltaAbsSum;
        private ValueKey deltaMin;
        private ValueKey deltaMax;

        private NumericAccumulator(ColumnType type, FrequencySketch deltas, int topK) {
            this.type = type;
            this.deltas = deltas;
            this.topK = topK;
        }

        private static NumericAccumulator create(ColumnType type, int exactLimit, int candidateCapacity,
                                                 int entropyCapacity) {
            boolean numeric = switch (type.kind()) {
                case INT32, INT64, DATE, TIMESTAMP_MILLIS, TIMESTAMP_MICROS,
                     FLOAT, DOUBLE, DECIMAL -> true;
                default -> false;
            };
            if (!numeric) {
                return new NumericAccumulator(type, null, 0);
            }
            return new NumericAccumulator(type,
                    new FrequencySketch(exactLimit, candidateCapacity, Math.min(entropyCapacity, 4096)),
                    5);
        }

        private void accept(ValueKey value) {
            switch (type.kind()) {
                case INT32, DATE -> acceptLong(value.longValue());
                case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> acceptLong(value.longValue());
                case DECIMAL -> acceptDecimal(new BigInteger(value.bytesValue()));
                case FLOAT -> acceptDouble(value.floatValue());
                case DOUBLE -> acceptDouble(value.doubleValue());
                default -> {
                    // not numeric
                }
            }
        }

        private void acceptLong(long value) {
            hasNumericValue = true;
            longMin = Math.min(longMin, value);
            longMax = Math.max(longMax, value);
            bitWidth = Math.max(bitWidth, signedBitWidth(value));
            if (value < 0) {
                negativeCount++;
            } else if (value == 0) {
                zeroCount++;
            }
        }

        private void acceptDecimal(BigInteger value) {
            hasNumericValue = true;
            if (decimalMin == null || value.compareTo(decimalMin) < 0) {
                decimalMin = value;
            }
            if (decimalMax == null || value.compareTo(decimalMax) > 0) {
                decimalMax = value;
            }
            bitWidth = Math.max(bitWidth, signedBitWidth(value));
            int sign = value.signum();
            if (sign < 0) {
                negativeCount++;
            } else if (sign == 0) {
                zeroCount++;
            }
        }

        private void acceptDouble(double value) {
            if (Double.isNaN(value)) {
                nanCount++;
                return;
            }
            hasNumericValue = true;
            doubleMin = Math.min(doubleMin, value);
            doubleMax = Math.max(doubleMax, value);
            bitWidth = Math.max(bitWidth, type.kind() == ColumnType.Kind.FLOAT ? 32 : 64);
            if (Double.isInfinite(value)) {
                if (value > 0) {
                    positiveInfinityCount++;
                } else {
                    negativeInfinityCount++;
                }
                return;
            }
            if (value < 0) {
                negativeCount++;
            } else if (value == 0.0) {
                zeroCount++;
                long bits = Double.doubleToRawLongBits(value);
                if (bits == Long.MIN_VALUE
                        || (type.kind() == ColumnType.Kind.FLOAT
                        && Float.floatToRawIntBits((float) value) == Integer.MIN_VALUE)) {
                    negativeZeroCount++;
                }
            }
        }

        private void addDelta(ValueKey previous, ValueKey current) {
            if (deltas == null) {
                return;
            }
            ValueKey delta = deltaKey(previous, current);
            if (delta == null) {
                return;
            }
            deltas.add(delta);
            deltaCount++;
            int sign = deltaSignum(delta);
            if (sign > 0) {
                deltaPositive++;
            } else if (sign < 0) {
                deltaNegative++;
            } else {
                deltaZero++;
            }
            deltaAbsSum += deltaAbs(delta);
            if (deltaMin == null || compareDelta(type, delta, deltaMin) < 0) {
                deltaMin = delta;
            }
            if (deltaMax == null || compareDelta(type, delta, deltaMax) > 0) {
                deltaMax = delta;
            }
        }

        private ValueKey deltaKey(ValueKey previous, ValueKey current) {
            switch (type.kind()) {
                case INT32, DATE -> {
                    return ValueKey.ofLong(current.longValue() - previous.longValue());
                }
                case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> {
                    try {
                        return ValueKey.ofLong(Math.subtractExact(current.longValue(), previous.longValue()));
                    } catch (ArithmeticException overflow) {
                        BigInteger delta = BigInteger.valueOf(current.longValue())
                                .subtract(BigInteger.valueOf(previous.longValue()));
                        return ValueKey.ofBytes(delta.toByteArray());
                    }
                }
                case DECIMAL -> {
                    BigInteger delta = new BigInteger(current.bytesValue())
                            .subtract(new BigInteger(previous.bytesValue()));
                    return ValueKey.ofBytes(delta.toByteArray());
                }
                case FLOAT, DOUBLE -> {
                    double left = type.kind() == ColumnType.Kind.FLOAT
                            ? previous.floatValue() : previous.doubleValue();
                    double right = type.kind() == ColumnType.Kind.FLOAT
                            ? current.floatValue() : current.doubleValue();
                    if (Double.isNaN(left) || Double.isNaN(right)) {
                        return null;
                    }
                    double delta = right - left;
                    if (Double.isNaN(delta)) {
                        return null;
                    }
                    return ValueKey.ofDouble(delta);
                }
                default -> {
                    return null;
                }
            }
        }

        private static int deltaSignum(ValueKey delta) {
            return switch (delta.kind()) {
                case ValueKey.LONG -> Long.signum(delta.longValue());
                case ValueKey.DOUBLE, ValueKey.FLOAT ->
                        delta.doubleValue() == 0.0 ? 0 : Double.compare(delta.doubleValue(), 0.0);
                case ValueKey.BYTES -> new BigInteger(delta.bytesValue()).signum();
                default -> 0;
            };
        }

        private static double deltaAbs(ValueKey delta) {
            return switch (delta.kind()) {
                case ValueKey.LONG -> Math.abs((double) delta.longValue());
                case ValueKey.DOUBLE, ValueKey.FLOAT -> Math.abs(delta.doubleValue());
                case ValueKey.BYTES -> new BigInteger(delta.bytesValue()).abs().doubleValue();
                default -> 0.0;
            };
        }

        private static int compareDelta(ColumnType type, ValueKey a, ValueKey b) {
            if (a.kind() == ValueKey.LONG && b.kind() == ValueKey.LONG) {
                return Long.compare(a.longValue(), b.longValue());
            }
            if (a.kind() == ValueKey.DOUBLE || a.kind() == ValueKey.FLOAT) {
                return Double.compare(a.doubleValue(), b.doubleValue());
            }
            BigInteger left = a.kind() == ValueKey.LONG
                    ? BigInteger.valueOf(a.longValue()) : new BigInteger(a.bytesValue());
            BigInteger right = b.kind() == ValueKey.LONG
                    ? BigInteger.valueOf(b.longValue()) : new BigInteger(b.bytesValue());
            return left.compareTo(right);
        }

        private static String formatDelta(ColumnType type, ValueKey delta) {
            int kind = delta.kind();
            if (kind == ValueKey.LONG) {
                return Long.toString(delta.longValue());
            }
            if (kind == ValueKey.DOUBLE || kind == ValueKey.FLOAT) {
                return type.kind() == ColumnType.Kind.FLOAT
                        ? Float.toString((float) delta.doubleValue())
                        : Double.toString(delta.doubleValue());
            }
            BigInteger value = new BigInteger(delta.bytesValue());
            if (type.kind() == ColumnType.Kind.DECIMAL) {
                return new BigDecimal(value, type.scale()).toPlainString();
            }
            return value.toString();
        }

        private NumericStats toStats(int nonNull, int topK) {
            if (deltas == null) {
                return null;
            }
            String min = null;
            String max = null;
            switch (type.kind()) {
                case INT32, DATE, INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> {
                    if (hasNumericValue) {
                        min = ValueFormatter.format(type, ValueKey.ofLong(longMin), MAX_DISPLAY_LENGTH);
                        max = ValueFormatter.format(type, ValueKey.ofLong(longMax), MAX_DISPLAY_LENGTH);
                    }
                }
                case DECIMAL -> {
                    if (decimalMin != null) {
                        min = new BigDecimal(decimalMin, type.scale()).toPlainString();
                        max = new BigDecimal(decimalMax, type.scale()).toPlainString();
                    }
                }
                case FLOAT, DOUBLE -> {
                    if (hasNumericValue) {
                        if (type.kind() == ColumnType.Kind.FLOAT) {
                            min = Float.toString((float) doubleMin);
                            max = Float.toString((float) doubleMax);
                        } else {
                            min = Double.toString(doubleMin);
                            max = Double.toString(doubleMax);
                        }
                    }
                }
                default -> {
                }
            }
            List<DeltaFrequency> topDeltas = new ArrayList<>();
            for (Map.Entry<ValueKey, Long> entry : deltas.topK(topK)) {
                topDeltas.add(new DeltaFrequency(
                        ValueFormatter.truncate(formatDelta(type, entry.getKey()), MAX_DISPLAY_LENGTH),
                        entry.getValue(),
                        deltaCount == 0 ? 0.0 : (double) entry.getValue() / deltaCount));
            }
            Double deltaEntropy = deltaCount == 0 ? null : deltas.entropyBits();
            return new NumericStats(
                    min, max, bitWidth,
                    negativeCount, zeroCount, nanCount,
                    positiveInfinityCount, negativeInfinityCount, negativeZeroCount,
                    deltaCount,
                    deltaMin == null ? null : ValueFormatter.truncate(formatDelta(type, deltaMin), MAX_DISPLAY_LENGTH),
                    deltaMax == null ? null : ValueFormatter.truncate(formatDelta(type, deltaMax), MAX_DISPLAY_LENGTH),
                    deltaCount == 0 ? 0.0 : deltaAbsSum / deltaCount,
                    deltaCount == 0 ? 0.0 : (double) deltaPositive / deltaCount,
                    deltaCount == 0 ? 0.0 : (double) deltaNegative / deltaCount,
                    deltaCount == 0 ? 0.0 : (double) deltaZero / deltaCount,
                    deltaEntropy,
                    deltas.entropyExact(),
                    topDeltas);
        }

        private static int signedBitWidth(long value) {
            if (value >= 0) {
                return Long.SIZE - Long.numberOfLeadingZeros(value) + 1;
            }
            return Long.SIZE - Long.numberOfLeadingZeros(~value) + 1;
        }

        private static int signedBitWidth(BigInteger value) {
            if (value.signum() >= 0) {
                return value.bitLength() + 1;
            }
            return value.negate().subtract(BigInteger.ONE).bitLength() + 1;
        }
    }

    private static final class StringAccumulator {

        private final ColumnType type;
        private int[] lengths = new int[16];
        private int lengthCount;
        private long totalLength;
        private int minLength = Integer.MAX_VALUE;
        private int maxLength;
        private long totalBytes;
        private long asciiBytes;
        private byte[] prefix;
        private int prefixLength;
        private byte[] previousBytes;
        private long adjacentPrefixSum;
        private long adjacentCount;
        private long uuidCount;
        private long urlCount;
        private long jsonCount;
        private long numericCount;
        private long idCount;

        private StringAccumulator(ColumnType type) {
            this.type = type;
        }

        private static StringAccumulator create(ColumnType type) {
            return switch (type.kind()) {
                case STRING, BINARY -> new StringAccumulator(type);
                default -> null;
            };
        }

        private void accept(ValueKey value) {
            if (type == null) {
                return;
            }
            byte[] bytes = value.bytesValue();
            int length = bytes.length;
            if (lengthCount == lengths.length) {
                lengths = Arrays.copyOf(lengths, lengths.length * 2);
            }
            lengths[lengthCount++] = length;
            totalLength += length;
            minLength = Math.min(minLength, length);
            maxLength = Math.max(maxLength, length);

            for (byte b : bytes) {
                totalBytes++;
                if ((b & 0x80) == 0) {
                    asciiBytes++;
                }
            }

            if (prefix == null) {
                prefix = bytes.clone();
                prefixLength = bytes.length;
            } else {
                prefixLength = commonPrefix(prefix, bytes, prefixLength);
            }
            if (previousBytes != null) {
                adjacentPrefixSum += commonPrefix(previousBytes, bytes, Integer.MAX_VALUE);
                adjacentCount++;
            }
            previousBytes = bytes;

            if (isUuid(bytes)) {
                uuidCount++;
            }
            if (isUrl(bytes)) {
                urlCount++;
            }
            if (isJson(bytes)) {
                jsonCount++;
            }
            if (isNumeric(bytes)) {
                numericCount++;
            }
            if (isId(bytes)) {
                idCount++;
            }
        }

        private StringStats toStats() {
            if (lengthCount == 0) {
                return new StringStats(0, 0, 0.0, 0, 0, 0,
                        List.of(0L, 0L, 0L, 0L, 0L), 0, 0.0, 1.0,
                        0.0, 0.0, 0.0, 0.0, 0.0);
            }
            int[] sorted = Arrays.copyOf(lengths, lengthCount);
            Arrays.sort(sorted);
            long[] buckets = new long[5];
            for (int length : sorted) {
                if (length <= 8) {
                    buckets[0]++;
                } else if (length <= 16) {
                    buckets[1]++;
                } else if (length <= 32) {
                    buckets[2]++;
                } else if (length <= 64) {
                    buckets[3]++;
                } else {
                    buckets[4]++;
                }
            }
            double count = lengthCount;
            return new StringStats(
                    minLength, maxLength, totalLength / count,
                    percentile(sorted, 0.50), percentile(sorted, 0.90), percentile(sorted, 0.99),
                    List.of(buckets[0], buckets[1], buckets[2], buckets[3], buckets[4]),
                    prefix == null ? 0 : prefixLength,
                    adjacentCount == 0 ? 0.0 : (double) adjacentPrefixSum / adjacentCount,
                    totalBytes == 0 ? 1.0 : (double) asciiBytes / totalBytes,
                    (double) uuidCount / count,
                    (double) urlCount / count,
                    (double) jsonCount / count,
                    (double) numericCount / count,
                    (double) idCount / count);
        }

        private StringShape classify(ColumnType type, long distinct, int nonNull) {
            if (type.kind() == ColumnType.Kind.BINARY) {
                return StringShape.BINARY;
            }
            if (nonNull == 0) {
                return StringShape.EMPTY;
            }
            double count = nonNull;
            if (uuidCount / count >= 0.90) {
                return StringShape.UUID;
            }
            if (urlCount / count >= 0.50) {
                return StringShape.URL;
            }
            if (jsonCount / count >= 0.50) {
                return StringShape.JSON;
            }
            if (numericCount / count >= 0.90) {
                return StringShape.NUMERIC_STRING;
            }
            boolean smallDictionary = distinct <= 64
                    && (nonNull <= 20 || distinct <= nonNull * 0.10)
                    && maxLength <= 64;
            if (smallDictionary) {
                return StringShape.ENUM;
            }
            if (idCount / count >= 0.90 && distinct > nonNull * 0.50) {
                return StringShape.ID;
            }
            return StringShape.TEXT;
        }

        private static int percentile(int[] sorted, double percentile) {
            int index = (int) Math.ceil(percentile * sorted.length) - 1;
            return sorted[Math.max(0, Math.min(sorted.length - 1, index))];
        }

        private static int commonPrefix(byte[] a, byte[] b, int limit) {
            int max = Math.min(Math.min(a.length, b.length), limit);
            int i = 0;
            while (i < max && a[i] == b[i]) {
                i++;
            }
            return i;
        }

        private static boolean isUuid(byte[] bytes) {
            if (bytes.length != 36
                    || bytes[8] != '-' || bytes[13] != '-' || bytes[18] != '-' || bytes[23] != '-') {
                return false;
            }
            for (int i = 0; i < bytes.length; i++) {
                if (i == 8 || i == 13 || i == 18 || i == 23) {
                    continue;
                }
                if (Character.digit(bytes[i], 16) < 0) {
                    return false;
                }
            }
            return true;
        }

        private static boolean isUrl(byte[] bytes) {
            return startsWithIgnoreCase(bytes, "http://")
                    || startsWithIgnoreCase(bytes, "https://")
                    || startsWithIgnoreCase(bytes, "ftp://")
                    || startsWithIgnoreCase(bytes, "www.");
        }

        private static boolean startsWithIgnoreCase(byte[] bytes, String prefix) {
            if (bytes.length < prefix.length()) {
                return false;
            }
            for (int i = 0; i < prefix.length(); i++) {
                char expected = Character.toLowerCase(prefix.charAt(i));
                char actual = Character.toLowerCase((char) (bytes[i] & 0xff));
                if (expected != actual) {
                    return false;
                }
            }
            return true;
        }

        private static boolean isJson(byte[] bytes) {
            int start = 0;
            int end = bytes.length - 1;
            while (start <= end && isSpace(bytes[start])) {
                start++;
            }
            while (end >= start && isSpace(bytes[end])) {
                end--;
            }
            if (start > end) {
                return false;
            }
            byte first = bytes[start];
            byte last = bytes[end];
            return (first == '{' && last == '}') || (first == '[' && last == ']');
        }

        private static boolean isSpace(byte value) {
            return value == ' ' || value == '\t' || value == '\n' || value == '\r';
        }

        private static boolean isNumeric(byte[] bytes) {
            if (bytes.length == 0) {
                return false;
            }
            int i = 0;
            if (bytes[0] == '-' || bytes[0] == '+') {
                i++;
            }
            if (i == bytes.length) {
                return false;
            }
            for (; i < bytes.length; i++) {
                if (bytes[i] < '0' || bytes[i] > '9') {
                    return false;
                }
            }
            return true;
        }

        private static boolean isId(byte[] bytes) {
            if (bytes.length < 4) {
                return false;
            }
            boolean hasDigit = false;
            for (byte value : bytes) {
                int c = value & 0xff;
                if (c >= '0' && c <= '9') {
                    hasDigit = true;
                } else if (!((c >= 'a' && c <= 'z')
                        || (c >= 'A' && c <= 'Z')
                        || c == '_' || c == '-' || c == '.' || c == ':')) {
                    return false;
                }
            }
            return hasDigit;
        }
    }
}
