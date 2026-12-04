package org.graphtreeheap.orcleader.profile;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HyperLogLogTest {

    @Test
    void estimatesLargeCardinalityWithinErrorBound() {
        HyperLogLog hll = new HyperLogLog();
        int distinct = 100_000;
        for (int i = 0; i < distinct; i++) {
            hll.add(Hashing.mix64(i));
        }
        long estimate = hll.estimate();
        double error = Math.abs(estimate - distinct) / (double) distinct;
        assertTrue(error < 0.05, "estimate " + estimate + " has error " + error);
    }

    @Test
    void repeatedValuesDoNotInflateTheEstimate() {
        HyperLogLog hll = new HyperLogLog();
        for (int i = 0; i < 50_000; i++) {
            hll.add(Hashing.mix64(i % 1_000));
        }
        long estimate = hll.estimate();
        double error = Math.abs(estimate - 1_000) / 1_000.0;
        assertTrue(error < 0.15, "estimate " + estimate + " has error " + error);
    }

    @Test
    void emptySketchIsZero() {
        assertEquals(0, new HyperLogLog().estimate());
    }
}
