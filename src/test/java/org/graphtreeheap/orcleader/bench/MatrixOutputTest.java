package org.graphtreeheap.orcleader.bench;

import org.junit.jupiter.api.Test;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MatrixOutputTest {
    @Test
    void reportsDiagnosticMinimaAndMissingColumnsWithoutClaimingAnOracle() {
        String report = MatrixOutput.summary(List.of(
                row("a", "SNAPPY", 100, "ok"),
                row("b", "ZSTD", 200, "ok"),
                row("c", "ZSTD", 0, "error: unavailable")));
        assertTrue(report.contains("sum of one-column minima: 300 bytes"));
        assertTrue(report.contains("coverage: 2/3 columns"));
        assertTrue(report.contains("not a whole-file oracle"));
        assertTrue(report.contains("Partial candidate search"));
        assertFalse(report.contains("oracle total"));
    }

    private static MatrixRow row(String column, String codec, long bytes, String status) {
        return new MatrixRow("input", column, "INT32", "ORC", "ORC_ADAPTIVE", codec, -1,
                10, 10, bytes, -1, -1, 1, 1, true, "", status, 0);
    }
}
