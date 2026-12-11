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
        Files.writeString(out, "previous-report");
        assertEquals(0, Main.run(new String[]{"oracle", "--input", input.toString(), "--out", out.toString(),
                "--temp-dir", temp.resolve("scratch").toString(), "--warmups", "0", "--repetitions", "1"}));
        String json = Files.readString(out);
        assertTrue(json.contains("\"measurementScope\": \"whole-table-file\""));
        assertTrue(json.contains("\"complete\": true"));
        assertTrue(json.contains("\"sha256\""));
        assertTrue(json.contains("\"oracleBytes\""));
    }
    @Test void refusesReportOverInputIncludingFilesystemAliasesBeforeReading() throws Exception {
        Path input = temp.resolve("source.csv");
        Files.writeString(input, "initial");
        Path symlink = temp.resolve("symlink.json"), hardlink = temp.resolve("hardlink.json");
        Files.createSymbolicLink(symlink, input);
        Files.createLink(hardlink, input);
        for (String contents : new String[]{"id\n1\n2\n", "not valid CSV: \"unclosed\n"}) {
            Files.writeString(input, contents);
            for (Path output : new Path[]{input, temp.resolve("./source.csv"), symlink, hardlink}) {
                var error = assertThrows(java.io.IOException.class, () -> Main.run(new String[]{
                        "oracle", "--input", input.toString(), "--out", output.toString(),
                        "--temp-dir", temp.resolve("must-not-be-created").toString()}));
                assertTrue(error.getMessage().contains("same file"), error.toString());
                assertEquals(contents, Files.readString(input));
                assertEquals(contents, Files.readString(output));
            }
        }
        assertTrue(Files.isSymbolicLink(symlink));
        assertFalse(Files.exists(temp.resolve("must-not-be-created")));
    }

    @Test void distinguishesRealFilesWhenParentSymlinksChangeDotDotResolution() throws Exception {
        Path elsewhere = Files.createDirectories(temp.resolve("elsewhere"));
        Path nested = Files.createDirectory(elsewhere.resolve("nested"));
        Files.createSymbolicLink(temp.resolve("route"), nested);
        Path input = temp.resolve("route/../data.csv");
        Path output = temp.resolve("data.csv");
        String contents = "id\n1\n2\n";
        Files.writeString(elsewhere.resolve("data.csv"), contents);
        Files.writeString(output, "previous-report");
        assertEquals(input.normalize(), output);
        assertFalse(Files.isSameFile(input, output));
        assertEquals(0, Main.run(new String[]{"oracle", "--input", input.toString(), "--out", output.toString(),
                "--temp-dir", temp.resolve("scratch").toString(), "--warmups", "0", "--repetitions", "1"}));
        assertEquals(contents, Files.readString(input));
        assertTrue(Files.readString(output).contains("whole-table-file"));
        assertTrue(Files.readString(output).contains(input.toRealPath().toString()));
    }

}
