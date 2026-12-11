package org.graphtreeheap.orcleader.bench;

import java.util.*;
import java.util.function.ToLongFunction;

/** Wall-clock trials; size reproducibility and round-trip are checked on every trial. */
public record TimingProtocol(int warmups, int repetitions) {
    public TimingProtocol {
        if (warmups < 0 || repetitions < 1) throw new IllegalArgumentException("invalid timing protocol");
    }
    public static TimingProtocol defaults() { return new TimingProtocol(1, 3); }
    @FunctionalInterface public interface Operation<T> { T run() throws Exception; }
    @FunctionalInterface public interface Verification<T> { boolean verify(T value) throws Exception; }
    public record Measurement<T>(T value, List<Long> writeTrials, List<Long> readTrials) {
        public long writeNanos() { return median(writeTrials); }
        public long readNanos() { return median(readTrials); }
    }
    public <T> Measurement<T> measure(Operation<T> write, Verification<T> verify, ToLongFunction<T> size)
            throws Exception {
        List<Long> writes = new ArrayList<>(), reads = new ArrayList<>();
        long expectedBytes = -1;
        T value = null;
        for (int trial = -warmups; trial < repetitions; trial++) {
            long start = System.nanoTime();
            value = write.run();
            long written = System.nanoTime() - start;
            start = System.nanoTime();
            if (!verify.verify(value)) throw new IllegalStateException("round-trip mismatch");
            long read = System.nanoTime() - start;
            long bytes = size.applyAsLong(value);
            if (expectedBytes >= 0 && bytes != expectedBytes) throw new IllegalStateException("non-reproducible file size");
            expectedBytes = bytes;
            if (trial >= 0) { writes.add(written); reads.add(read); }
        }
        return new Measurement<>(value, List.copyOf(writes), List.copyOf(reads));
    }
    private static long median(List<Long> values) {
        List<Long> sorted = new ArrayList<>(values);
        sorted.sort(Long::compare);
        return sorted.get(sorted.size() / 2);
    }
    public Map<String, Object> toMap() {
        return Map.of("warmups", warmups, "repetitions", repetitions, "aggregation", "upper-median",
                "writeScope", "complete writer invocation through close; matrix Parquet also reads output footer",
                "readScope", "complete decode and equality verification", "cache", "OS/JVM caches retained; no cold-I/O claim",
                "sizeCheck", "all warmups and repetitions must have identical file size");
    }
}
