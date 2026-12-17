package org.graphtreeheap.orcleader.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import static org.junit.jupiter.api.Assertions.*;

class MainOrcPlanTest {
    @TempDir Path temp;
    @Test void routesEveryCommandByThePersistedFormat() throws Exception {
        Path input = temp.resolve("input.csv"), plan = temp.resolve("plan.json"), schema = temp.resolve("schema.json"), out = temp.resolve("out.orc");
        Files.writeString(input, "token\n001\n01\n");
        Files.writeString(schema, "{\"fields\":[{\"name\":\"token\",\"type\":\"STRING\",\"nullable\":true}]}");
        assertEquals(0, Main.run(new String[]{"plan", "--format", "orc", "--input", input.toString(), "--out", plan.toString(), "--max-candidates", "0", "--temp-dir", temp.resolve("tmp").toString()}));
        assertEquals(0, Main.run(new String[]{"explain", "--plan", plan.toString()}));
        assertEquals(0, Main.run(new String[]{"convert", "--plan", plan.toString(), "--out", out.toString(), "--csv-schema", schema.toString(), "--json"}));
        assertEquals(0, Main.run(new String[]{"verify", "--plan", plan.toString(), "--file", out.toString(), "--csv-schema", schema.toString()}));
        assertTrue(Files.size(out) > 0);
    }
    @Test void rejectsUnknownOutputFormat() throws Exception {
        Path input = temp.resolve("input.csv"); Files.writeString(input, "x\n1\n");
        assertThrows(IllegalArgumentException.class, () -> Main.run(new String[]{"plan", "--format", "avro", "--input", input.toString(), "--out", temp.resolve("plan.json").toString()}));
    }
}
