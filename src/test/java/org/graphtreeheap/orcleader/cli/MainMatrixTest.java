package org.graphtreeheap.orcleader.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MainMatrixTest {
    @TempDir
    Path temp;

    @Test
    void partialCandidateFailureReturnsNonzeroAndKeepsDiagnostics() throws IOException {
        Path input = temp.resolve("partial.csv");
        Files.writeString(input, "flag\ntrue\nfalse\n");
        Path out = temp.resolve("partial-out");
        int code = Main.run(new String[]{"matrix", "--input", input.toString(), "--format", "parquet",
                "--codecs", "uncompressed,lzo", "--out", out.toString(),
                "--temp-dir", temp.resolve("scratch").toString()});
        assertEquals(1, code);
        String matrix = Files.readString(out.resolve("matrix.csv"));
        assertTrue(matrix.contains(",ok"));
        assertTrue(matrix.contains("error:"));
    }

    @Test
    void orcFiltersComposeInEitherOrder() throws IOException {
        Path input = temp.resolve("input.csv");
        Files.writeString(input, "id\n1\n2\n");
        List<String[]> options = List.of(
                new String[]{"--orc-codecs", "ZSTD", "--orc-strategies", "COMPRESSION"},
                new String[]{"--orc-strategies", "COMPRESSION", "--orc-codecs", "ZSTD"});
        for (int i = 0; i < options.size(); i++) {
            Path out = temp.resolve("out" + i);
            List<String> args = new ArrayList<>(List.of("matrix", "--input", input.toString(),
                    "--format", "orc", "--out", out.toString(), "--temp-dir", temp.resolve("scratch").toString()));
            args.addAll(List.of(options.get(i)));
            assertEquals(0, Main.run(args.toArray(String[]::new)));
            List<String> lines = Files.readAllLines(out.resolve("matrix.csv"));
            assertEquals(2, lines.size(), "one header and one selected candidate");
            assertTrue(lines.get(1).contains("ZSTD/SPEED+COMPRESSION"));
        }
    }
}
