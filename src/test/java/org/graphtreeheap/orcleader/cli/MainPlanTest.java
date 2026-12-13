package org.graphtreeheap.orcleader.cli;

import org.graphtreeheap.orcleader.plan.PlanIO;
import org.graphtreeheap.orcleader.table.ColumnType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import static org.junit.jupiter.api.Assertions.*;

class MainPlanTest {
    @TempDir Path temp;
    @Test void plansLiteralCsvTokensAndExplainsTheSavedFile() throws Exception {
        Path input = temp.resolve("input.csv"), output = temp.resolve("plan.json");
        Files.writeString(input, "id,amount\n1,0.000000001\n01,large\n2,\n");
        assertEquals(0, Main.run(new String[]{"plan", "--input", input.toString(), "--out", output.toString(),
                "--full-scan", "--temp-dir", temp.resolve("scratch").toString()}));
        var plan = PlanIO.read(output);
        assertEquals(3, plan.source().rows());
        assertEquals(ColumnType.Kind.STRING, plan.schema().get(0).type().kind());
        assertEquals(3, plan.fullScan().get(0).distinct());
        assertEquals(0, Main.run(new String[]{"explain", "--plan", output.toString()}));
        assertTrue(plan.sampling().completeInput());
    }
    @Test void protectsSourceAndOracleAliasesBeforeStartingPlanning() throws Exception {
        Path source = temp.resolve("source.csv"), alias = temp.resolve("alias.json");
        String contents = "invalid data\n"; Files.writeString(source, contents);
        Files.createSymbolicLink(alias, source);
        assertThrows(java.io.IOException.class, () -> Main.run(new String[]{"plan", "--input", source.toString(), "--out", alias.toString()}));
        assertEquals(contents, Files.readString(source));
        Path report = temp.resolve("oracle.json"); Files.writeString(report, "oracle");
        assertThrows(java.io.IOException.class, () -> Main.run(new String[]{"plan", "--input", source.toString(),
                "--oracle", report.toString(), "--out", report.toString()}));
        assertEquals("oracle", Files.readString(report));
    }
}
