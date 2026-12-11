package org.graphtreeheap.orcleader.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import static org.junit.jupiter.api.Assertions.*;

class MainOracleTest {
    @TempDir Path temp;
    @Test void exposesWholeFileSearchAndPreservesFailureReasons() throws Exception {
        Path input = temp.resolve("tiny.csv"), out = temp.resolve("oracle.json");
        Files.writeString(input, "flag\ntrue\nfalse\ntrue\n");
        assertEquals(0, Main.run(new String[]{"oracle", "--input", input.toString(), "--out", out.toString(),
                "--temp-dir", temp.resolve("scratch").toString(), "--warmups", "0", "--repetitions", "1"}));
        String json = Files.readString(out);
        assertTrue(json.contains("\"measurementScope\": \"whole-table-file\""));
        assertTrue(json.contains("\"complete\": true"));
        assertTrue(json.contains("\"sha256\""));
        assertTrue(json.contains("\"oracleBytes\""));
    }
}
