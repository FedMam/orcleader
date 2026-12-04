package org.graphtreeheap.orcleader.profile;

/**
 * A compact HyperLogLog cardinality estimator.
 *
 * <p>Precision 14 gives 16 384 registers (16 KB) and roughly 0.8% relative
 * error, which is plenty for choosing between encodings. Linear counting is
 * used for small cardinalities and the standard large-range correction is
 * applied when the estimate approaches 2<sup>64</sup>.
 */
public final class HyperLogLog {

    static final int PRECISION = 14;
    static final int REGISTERS = 1 << PRECISION;
    private static final double ALPHA = 0.7213 / (1.0 + 1.079 / REGISTERS);
    private static final double TWO_POW_64 = 18_446_744_073_709_551_616.0;

    private final byte[] registers = new byte[REGISTERS];
    private int zeroRegisters = REGISTERS;

    public void add(long hash) {
        int index = (int) (hash >>> (Long.SIZE - PRECISION));
        int rank = Long.numberOfLeadingZeros(hash << PRECISION) + 1;
        int maxRank = Long.SIZE - PRECISION + 1;
        if (rank > maxRank) {
            rank = maxRank;
        }
        if (rank > registers[index]) {
            if (registers[index] == 0) {
                zeroRegisters--;
            }
            registers[index] = (byte) rank;
        }
    }

    /** Returns the estimated number of distinct values seen so far. */
    public long estimate() {
        double harmonic = 0.0;
        for (byte register : registers) {
            harmonic += 1.0 / (1L << register);
        }
        double raw = ALPHA * REGISTERS * (double) REGISTERS / harmonic;

        if (raw <= 2.5 * REGISTERS) {
            if (zeroRegisters == REGISTERS) {
                return 0;
            }
            double linear = REGISTERS * Math.log((double) REGISTERS / zeroRegisters);
            return Math.max(0, Math.round(linear));
        }
        if (raw > TWO_POW_64 / 30.0) {
            double corrected = -TWO_POW_64 * Math.log(1.0 - raw / TWO_POW_64);
            return Math.max(0, Math.round(corrected));
        }
        return Math.max(0, Math.round(raw));
    }

    public double relativeError() {
        return 1.04 / Math.sqrt(REGISTERS);
    }
}
