package org.graphtreeheap.orcleader.profile;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Bounded frequency + cardinality sketch for one value stream.
 *
 * <p>Small streams are counted exactly. Once the exact map would exceed its
 * budget the sketch switches to three bounded structures: a HyperLogLog for
 * cardinality, a count-min sketch for approximate frequencies, and a tiny
 * candidate heap for the most frequent values. A reservoir sample keeps the
 * entropy estimate usable even when the cardinality is large.
 */
final class FrequencySketch {

    private final int exactLimit;
    private final int candidateCapacity;
    private final int entropyCapacity;

    private Map<ValueKey, Long> exact = new LinkedHashMap<>();
    private boolean exactMode = true;
    private long observations;

    private HyperLogLog hll;
    private CountMinSketch countMin;
    private CandidateHeap candidates;
    private final List<ValueKey> entropyReservoir = new ArrayList<>();
    private long reservoirSeen;
    private long randomState = 0x9e3779b97f4a7c15L;

    FrequencySketch(int exactLimit, int candidateCapacity, int entropyCapacity) {
        if (exactLimit < 0) {
            throw new IllegalArgumentException("exactLimit must be non-negative: " + exactLimit);
        }
        this.exactLimit = exactLimit;
        this.candidateCapacity = Math.max(1, candidateCapacity);
        this.entropyCapacity = Math.max(1, entropyCapacity);
    }

    void add(ValueKey value) {
        observations++;
        if (exactMode) {
            Long previous = exact.get(value);
            if (previous != null) {
                exact.put(value, previous + 1);
                return;
            }
            if (exact.size() < exactLimit) {
                exact.put(value, 1L);
                return;
            }
            overflow();
        }

        long hash = value.hash64();
        hll.add(hash);
        int estimate = countMin.addAndEstimate(hash, 1);
        candidates.offer(value, estimate);
        reservoirAdd(value);
    }

    private void overflow() {
        exactMode = false;
        hll = new HyperLogLog();
        countMin = new CountMinSketch(2048, 4);
        candidates = new CandidateHeap(candidateCapacity);

        for (Map.Entry<ValueKey, Long> entry : exact.entrySet()) {
            ValueKey key = entry.getKey();
            long count = entry.getValue();
            long hash = key.hash64();
            hll.add(hash);
            countMin.add(hash, saturate(count));
            candidates.offer(key, saturate(count));
            for (long i = 0; i < count; i++) {
                reservoirAdd(key);
            }
        }
        exact = null;
    }

    private static int saturate(long value) {
        return (int) Math.min(Integer.MAX_VALUE, Math.max(0, value));
    }

    long observations() {
        return observations;
    }

    long distinctCount() {
        return exactMode ? exact.size() : hll.estimate();
    }

    boolean distinctExact() {
        return exactMode;
    }

    boolean entropyExact() {
        return exactMode;
    }

    /** Returns up to {@code k} frequent values, ordered by count (ties by hash). */
    List<Map.Entry<ValueKey, Long>> topK(int k) {
        if (k <= 0 || observations == 0) {
            return List.of();
        }
        if (exactMode) {
            List<Map.Entry<ValueKey, Long>> entries = new ArrayList<>(exact.entrySet());
            entries.sort(Comparator.<Map.Entry<ValueKey, Long>>comparingLong(Map.Entry::getValue)
                    .reversed()
                    .thenComparingLong(entry -> entry.getKey().hash64()));
            return entries.size() <= k ? entries : new ArrayList<>(entries.subList(0, k));
        }
        return candidates.topK(k);
    }

    /**
     * Shannon entropy in bits per value. Exact when the exact map fit; otherwise
     * estimated from a uniform reservoir sample with a Miller-Madow correction.
     */
    double entropyBits() {
        if (observations == 0) {
            return 0;
        }
        if (exactMode) {
            double entropy = 0.0;
            for (long count : exact.values()) {
                double p = (double) count / observations;
                entropy -= p * (Math.log(p) / Math.log(2));
            }
            return entropy;
        }

        int sampleSize = entropyReservoir.size();
        if (sampleSize == 0) {
            return 0;
        }
        Map<ValueKey, Integer> counts = new LinkedHashMap<>();
        for (ValueKey value : entropyReservoir) {
            counts.merge(value, 1, Integer::sum);
        }
        double entropy = 0.0;
        for (int count : counts.values()) {
            double p = (double) count / sampleSize;
            entropy -= p * (Math.log(p) / Math.log(2));
        }
        // Miller-Madow reduces the downward bias of the plug-in estimator.
        entropy += (counts.size() - 1) / (2.0 * sampleSize * Math.log(2));
        long distinct = distinctCount();
        if (distinct > 1) {
            entropy = Math.min(entropy, Math.log(distinct) / Math.log(2));
        }
        return Math.max(0.0, entropy);
    }

    private void reservoirAdd(ValueKey value) {
        long seen = reservoirSeen++;
        if (entropyReservoir.size() < entropyCapacity) {
            entropyReservoir.add(value);
            return;
        }
        long drawn = nextRandom() % (seen + 1);
        if (drawn < entropyCapacity) {
            entropyReservoir.set((int) drawn, value);
        }
    }

    private long nextRandom() {
        long x = randomState;
        x ^= x << 13;
        x ^= x >>> 7;
        x ^= x << 17;
        randomState = x;
        return x & Long.MAX_VALUE;
    }

    private static final class CountMinSketch {

        private static final long[] SEEDS = {
                0x9e3779b97f4a7c15L,
                0xc2b2ae3d27d4eb4fL,
                0x165667b19e3779f9L,
                0xd6e8feb86659fd93L,
                0xa0761d6478bd642fL,
                0xe7037ed1a0b428dbL
        };

        private final int width;
        private final int depth;
        private final int[] cells;

        private CountMinSketch(int width, int depth) {
            if (Integer.bitCount(width) != 1) {
                throw new IllegalArgumentException("width must be a power of two: " + width);
            }
            this.width = width;
            this.depth = Math.min(depth, SEEDS.length);
            this.cells = new int[width * this.depth];
        }

        private void add(long hash, int weight) {
            for (int row = 0; row < depth; row++) {
                int index = (int) (Hashing.mix64(hash + SEEDS[row]) & (width - 1));
                int position = row * width + index;
                long updated = (long) cells[position] + weight;
                cells[position] = (int) Math.min(Integer.MAX_VALUE, updated);
            }
        }

        private int addAndEstimate(long hash, int weight) {
            add(hash, weight);
            int estimate = Integer.MAX_VALUE;
            for (int row = 0; row < depth; row++) {
                int index = (int) (Hashing.mix64(hash + SEEDS[row]) & (width - 1));
                estimate = Math.min(estimate, cells[row * width + index]);
            }
            return estimate;
        }
    }

    private static final class Candidate {

        private ValueKey key;
        private int score;
        private int index;

        private Candidate(ValueKey key, int score, int index) {
            this.key = key;
            this.score = score;
            this.index = index;
        }
    }

    private static final class CandidateHeap {

        private final int capacity;
        private final List<Candidate> heap = new ArrayList<>();
        private final Map<ValueKey, Candidate> byKey = new HashMap<>();

        private CandidateHeap(int capacity) {
            this.capacity = capacity;
        }

        private void offer(ValueKey key, int score) {
            Candidate existing = byKey.get(key);
            if (existing != null) {
                existing.score = score;
                siftDown(existing.index);
                return;
            }
            if (heap.size() < capacity) {
                Candidate candidate = new Candidate(key, score, heap.size());
                heap.add(candidate);
                byKey.put(key, candidate);
                siftUp(candidate.index);
                return;
            }
            Candidate root = heap.get(0);
            if (score > root.score) {
                byKey.remove(root.key);
                root.key = key;
                root.score = score;
                byKey.put(key, root);
                siftDown(0);
            }
        }

        private List<Map.Entry<ValueKey, Long>> topK(int k) {
            List<Candidate> copy = new ArrayList<>(heap);
            copy.sort(Comparator.<Candidate>comparingInt(candidate -> candidate.score)
                    .reversed()
                    .thenComparingLong(candidate -> candidate.key.hash64()));
            int size = Math.min(k, copy.size());
            List<Map.Entry<ValueKey, Long>> result = new ArrayList<>(size);
            for (int i = 0; i < size; i++) {
                Candidate candidate = copy.get(i);
                result.add(Map.entry(candidate.key, (long) candidate.score));
            }
            return result;
        }

        private void siftUp(int index) {
            Candidate candidate = heap.get(index);
            while (index > 0) {
                int parent = (index - 1) >>> 1;
                Candidate parentCandidate = heap.get(parent);
                if (parentCandidate.score <= candidate.score) {
                    break;
                }
                heap.set(index, parentCandidate);
                parentCandidate.index = index;
                index = parent;
            }
            heap.set(index, candidate);
            candidate.index = index;
        }

        private void siftDown(int index) {
            Candidate candidate = heap.get(index);
            int half = heap.size() >>> 1;
            while (index < half) {
                int left = (index << 1) + 1;
                int right = left + 1;
                int smallest = left;
                if (right < heap.size() && heap.get(right).score < heap.get(left).score) {
                    smallest = right;
                }
                Candidate child = heap.get(smallest);
                if (candidate.score <= child.score) {
                    break;
                }
                heap.set(index, child);
                child.index = index;
                index = smallest;
            }
            heap.set(index, candidate);
            candidate.index = index;
        }
    }
}
