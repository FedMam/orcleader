package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.ColumnType;
import org.graphtreeheap.orcleader.table.Table;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CrossColumnAnalyzerTest {

    private final ColumnProfiler profiler = new ColumnProfiler(5, 1024, 10_000);

    @Test
    void constantColumnsDoNotCreateTrivialHints() {
        int rows = 120;
        int[] constant = new int[rows];
        Arrays.fill(constant, 7);
        int[] parity = new int[rows];
        int[] flag = new int[rows];
        int[] modulo = new int[rows];
        for (int i = 0; i < rows; i++) {
            parity[i] = i % 3;
            flag[i] = (i + 3) % 3;
            modulo[i] = i % 5;
        }

        Table table = Table.of(List.of(
                Column.ints("constant", ColumnType.int32(), constant, new BitSet()),
                Column.ints("parity", ColumnType.int32(), parity, new BitSet()),
                Column.ints("flag", ColumnType.int32(), flag, new BitSet()),
                Column.ints("modulo", ColumnType.int32(), modulo, new BitSet())));

        List<ColumnProfile> profiles = new ArrayList<>();
        for (Column column : table.columns()) {
            profiles.add(profiler.profile(column));
        }
        CrossColumnStats stats = CrossColumnAnalyzer.analyze(table, profiles);

        assertFalse(stats.sharedDictionaries().stream().anyMatch(dictionary ->
                        dictionary.columnA().equals("constant")
                                || dictionary.columnB().equals("constant")),
                "a constant column has no dictionary to share");
        assertFalse(stats.functionalDependencies().stream().anyMatch(dependency ->
                        dependency.determinant().equals("constant")
                                || dependency.dependent().equals("constant")),
                "a constant column must not appear as a determinant or dependent");

        // Two columns with the same three-value set are still a real shared dictionary.
        assertTrue(stats.sharedDictionaries().stream().anyMatch(dictionary ->
                        Set.of(dictionary.columnA(), dictionary.columnB())
                                .equals(Set.of("parity", "flag"))),
                "parity and flag share {0, 1, 2}");
    }
}
