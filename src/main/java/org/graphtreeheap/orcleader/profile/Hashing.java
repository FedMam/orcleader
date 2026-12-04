package org.graphtreeheap.orcleader.profile;

/**
 * Small, dependency-free hashing helpers used by the profiler.
 *
 * <p>Cardinality sketches need a well-mixed 64-bit hash; the final avalanche
 * from MurmurHash3 is cheap and spreads both tiny integers and long byte arrays
 * evenly enough for HyperLogLog.
 */
final class Hashing {

    private Hashing() {
    }

    static long hash64(byte[] value) {
        long hash = 0xcbf29ce484222325L;
        for (byte b : value) {
            hash ^= b & 0xffL;
            hash *= 0x100000001b3L;
        }
        return mix64(hash);
    }

    static long mix64(long value) {
        long z = value;
        z = (z ^ (z >>> 33)) * 0xff51afd7ed558ccdL;
        z = (z ^ (z >>> 33)) * 0xc4ceb9fe1a85ec53L;
        return z ^ (z >>> 33);
    }
}
