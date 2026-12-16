package org.graphtreeheap.orcleader.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import static org.junit.jupiter.api.Assertions.*;

class MainConversionTest {
    @TempDir Path temp;
    @Test void runsPlanConvertVerifyForExplicitCsvWithoutLosingLeadingZeros() throws Exception {
        Path source = temp.resolve("input.csv"), schema = temp.resolve("schema.json"), plan = temp.resolve("plan.json"), out = temp.resolve("output.parquet");
        Files.writeString(source, "id\n01\n1\n");
        Files.writeString(schema, "{\"fields\":[{\"name\":\"id\",\"type\":\"STRING\",\"nullable\":false}]}");
        assertEquals(0, Main.run(new String[]{"plan", "--input", source.toString(), "--out", plan.toString(), "--temp-dir", temp.resolve("scratch").toString()}));
        assertEquals(0, Main.run(new String[]{"convert", "--plan", plan.toString(), "--out", out.toString(), "--csv-schema", schema.toString(), "--json"}));
        assertEquals(0, Main.run(new String[]{"verify", "--plan", plan.toString(), "--file", out.toString(), "--csv-schema", schema.toString()}));
    }
    @Test void rejectsMissingAndAmbiguousOutputArguments() {
        assertThrows(IllegalArgumentException.class, () -> Main.run(new String[]{"convert", "--out", "output"}));
        assertThrows(IllegalArgumentException.class, () -> Main.run(new String[]{"verify", "--plan", "plan", "--out", "output"}));
        assertThrows(IllegalArgumentException.class, () -> Main.run(new String[]{"convert", "--plan", "plan", "--out", "a", "--out", "b"}));
    }
}
