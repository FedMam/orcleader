package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.Table;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Cheap cross-column hints. These are intentionally bounded: low-cardinality
 * candidates only, a capped number of pairs, and a capped number of rows for
 * the functional-dependency check.
 */
final class CrossColumnAnalyzer {

    private static final int MAX_DICTIONARY_COLUMNS = 48;
    private static final int MAX_DICTIONARY_DISTINCT = 128;
    private static final int MAX_FD_DETERMINANTS = 16;
    private static final int MAX_FD_DEPENDENTS = 64;
    private static final int MAX_FD_ROWS = 10_000;
    private static final int MAX_FDS = 20;

    private CrossColumnAnalyzer() {
    }

    static CrossColumnStats analyze(Table table, List<ColumnProfile> profiles) {
        return new CrossColumnStats(
                candidateSortKeys(profiles),
                sharedDictionaries(table, profiles),
                functionalDependencies(table, profiles));
    }

    private static List<String> candidateSortKeys(List<ColumnProfile> profiles) {
        List<ColumnProfile> candidates = new ArrayList<>();
        for (ColumnProfile profile : profiles) {
            if (profile.nonNullCount() < 2) {
                continue;
            }
            Order order = profile.sortedness().order();
            boolean ordered = order == Order.INCREASING || order == Order.NON_DECREASING;
            if (ordered || profile.sortedness().increasingRatio() >= 0.95) {
                candidates.add(profile);
            }
        }
        candidates.sort(Comparator.comparingDouble(
                        (ColumnProfile profile) -> profile.sortedness().increasingRatio())
                .reversed()
                .thenComparing(ColumnProfile::name));
        List<String> names = new ArrayList<>();
        for (ColumnProfile profile : candidates) {
            if (names.size() == 10) {
                break;
            }
            names.add(profile.name());
        }
        return names;
    }

    private static List<CrossColumnStats.SharedDictionary> sharedDictionaries(
            Table table, List<ColumnProfile> profiles) {
        List<ColumnProfile> lowCardinality = new ArrayList<>();
        for (ColumnProfile profile : profiles) {
            // A constant column has no dictionary to share; including it floods
            // the hints with trivial pairs.
            if (profile.distinctExact()
                    && profile.distinctCount() > 1
                    && profile.distinctCount() <= MAX_DICTIONARY_DISTINCT) {
                lowCardinality.add(profile);
                if (lowCardinality.size() == MAX_DICTIONARY_COLUMNS) {
                    break;
                }
            }
        }
        if (lowCardinality.size() < 2) {
            return List.of();
        }

        List<Set<ValueKey>> sets = new ArrayList<>(lowCardinality.size());
        for (ColumnProfile profile : lowCardinality) {
            sets.add(valueSet(table.column(profile.name())));
        }

        List<CrossColumnStats.SharedDictionary> result = new ArrayList<>();
        for (int i = 0; i < lowCardinality.size(); i++) {
            for (int j = i + 1; j < lowCardinality.size(); j++) {
                Set<ValueKey> left = sets.get(i);
                Set<ValueKey> right = sets.get(j);
                if (left.isEmpty() || right.isEmpty()) {
                    continue;
                }
                Set<ValueKey> intersection = new HashSet<>(left);
                intersection.retainAll(right);
                Set<ValueKey> union = new HashSet<>(left);
                union.addAll(right);
                double jaccard = (double) intersection.size() / union.size();
                // Binary sets are universal; a two-value "dictionary" says nothing.
                if (union.size() >= 3 && intersection.size() > 0 && jaccard >= 0.50) {
                    result.add(new CrossColumnStats.SharedDictionary(
                            lowCardinality.get(i).name(),
                            lowCardinality.get(j).name(),
                            intersection.size(),
                            union.size(),
                            jaccard));
                }
            }
        }
        result.sort(Comparator.comparingDouble(CrossColumnStats.SharedDictionary::jaccard)
                .reversed()
                .thenComparing(Comparator.comparingLong(
                        CrossColumnStats.SharedDictionary::unionValues).reversed())
                .thenComparing(CrossColumnStats.SharedDictionary::columnA)
                .thenComparing(CrossColumnStats.SharedDictionary::columnB));
        return result.size() <= 20 ? result : new ArrayList<>(result.subList(0, 20));
    }

    private static List<CrossColumnStats.FunctionalDependency> functionalDependencies(
            Table table, List<ColumnProfile> profiles) {
        List<ColumnProfile> determinants = new ArrayList<>();
        for (ColumnProfile profile : profiles) {
            if (profile.distinctExact()
                    && profile.distinctCount() > 1
                    && profile.distinctCount() <= 32
                    && profile.nonNullCount() > 0) {
                determinants.add(profile);
                if (determinants.size() == MAX_FD_DETERMINANTS) {
                    break;
                }
            }
        }
        if (determinants.isEmpty()) {
            return List.of();
        }

        List<ColumnProfile> dependents = new ArrayList<>();
        for (ColumnProfile profile : profiles) {
            // Constant columns are trivially dependent on everything.
            if (profile.nonNullCount() > 0 && profile.distinctCount() > 1) {
                dependents.add(profile);
                if (dependents.size() == MAX_FD_DEPENDENTS) {
                    break;
                }
            }
        }

        List<CrossColumnStats.FunctionalDependency> result = new ArrayList<>();
        int rowsToCheck = Math.min(table.rowCount(), MAX_FD_ROWS);
        for (ColumnProfile determinant : determinants) {
            Column left = table.column(determinant.name());
            for (ColumnProfile dependent : dependents) {
                if (determinant.name().equals(dependent.name())) {
                    continue;
                }
                Column right = table.column(dependent.name());
                Map<ValueKey, ValueKey> mapping = new HashMap<>();
                Set<ValueKey> observedLeft = new HashSet<>();
                long checked = 0;
                boolean holds = true;
                for (int row = 0; row < rowsToCheck && holds; row++) {
                    if (left.isNull(row) || right.isNull(row)) {
                        continue;
                    }
                    ValueKey leftValue = ValueKey.of(left, row);
                    ValueKey rightValue = ValueKey.of(right, row);
                    observedLeft.add(leftValue);
                    ValueKey previous = mapping.putIfAbsent(leftValue, rightValue);
                    if (previous != null && !previous.equals(rightValue)) {
                        holds = false;
                    }
                    checked++;
                }
                // A determinant that never varies in the checked rows proves nothing.
                if (holds && checked > 0 && observedLeft.size() > 1) {
                    result.add(new CrossColumnStats.FunctionalDependency(
                            determinant.name(), dependent.name(), checked));
                    if (result.size() == MAX_FDS) {
                        return result;
                    }
                }
            }
        }
        return result;
    }

    private static Set<ValueKey> valueSet(Column column) {
        Set<ValueKey> values = new LinkedHashSet<>();
        for (int row = 0; row < column.size(); row++) {
            if (!column.isNull(row)) {
                values.add(ValueKey.of(column, row));
            }
        }
        return values;
    }
}
