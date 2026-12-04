package org.graphtreeheap.orcleader.profile;

import java.util.List;

/** Cross-column hints gathered after the per-column pass. */
public record CrossColumnStats(
        List<String> candidateSortKeys,
        List<SharedDictionary> sharedDictionaries,
        List<FunctionalDependency> functionalDependencies) {

    public CrossColumnStats {
        candidateSortKeys = List.copyOf(candidateSortKeys);
        sharedDictionaries = List.copyOf(sharedDictionaries);
        functionalDependencies = List.copyOf(functionalDependencies);
    }

    public static CrossColumnStats empty() {
        return new CrossColumnStats(List.of(), List.of(), List.of());
    }

    /**
     * Two low-cardinality columns with overlapping value sets. {@code jaccard}
     * is the intersection over union of the sampled distinct values.
     */
    public record SharedDictionary(
            String columnA,
            String columnB,
            long sharedValues,
            long unionValues,
            double jaccard) {
    }

    /** A sampled functional dependency: determinant value implies dependent value. */
    public record FunctionalDependency(
            String determinant,
            String dependent,
            long checkedRows) {
    }
}
