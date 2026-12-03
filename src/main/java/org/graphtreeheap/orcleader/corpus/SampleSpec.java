package org.graphtreeheap.orcleader.corpus;

/**
 * How many rows to sample and how many contiguous windows to spread them over.
 */
public record SampleSpec(int maxRows, int windows) {

    public SampleSpec {
        if (maxRows < 1) {
            throw new IllegalArgumentException("maxRows must be positive: " + maxRows);
        }
        if (windows < 1) {
            throw new IllegalArgumentException("windows must be positive: " + windows);
        }
    }

    public static SampleSpec of(int maxRows, int windows) {
        return new SampleSpec(maxRows, windows);
    }

    public static SampleSpec defaultSpec() {
        return new SampleSpec(20_000, 4);
    }

    public int rowsPerWindow(int window, int effectiveWindows) {
        int base = maxRows / effectiveWindows;
        int remainder = maxRows % effectiveWindows;
        return base + (window < remainder ? 1 : 0);
    }
}
