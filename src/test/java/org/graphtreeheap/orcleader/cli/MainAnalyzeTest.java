package org.graphtreeheap.orcleader.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MainAnalyzeTest {

    @TempDir
    Path tempDir;

    @Test
    void csvOverridesAreIndependentOfTheirOrder() throws IOException {
        Path file = tempDir.resolve("tabs.csv");
        Files.writeString(file, "id\tname\n1\t\n");
        java.util.List<String[]> options = java.util.List.of(
                new String[]{"--csv-delimiter", "tab", "--keep-empty", "--csv-header"},
                new String[]{"--csv-header", "--keep-empty", "--csv-delimiter", "tab"});
        for (int i = 0; i < options.size(); i++) {
            Path json = tempDir.resolve("order" + i + ".json");
            java.util.List<String> args = new java.util.ArrayList<>(java.util.List.of(
                    "analyze", "--input", file.toString(), "--json", json.toString()));
            args.addAll(java.util.List.of(options.get(i)));
            captureStdout(() -> Main.run(args.toArray(String[]::new)));
            String report = Files.readString(json);
            assertTrue(report.contains("\"type\": \"INT32\""));
            assertTrue(report.contains("\"sample\": {\n    \"rows\": 1"));
            assertFalse(report.contains("\"nulls\": 1"));
        }
    }

    @Test
    void keepEmptyPreservesEachInputDialect() throws IOException {
        for (String extension : java.util.List.of("csv", "tbl")) {
            Path file = tempDir.resolve("empty." + extension);
            Files.writeString(file, extension.equals("csv") ? "id,name\n1,\n" : "1||\n");
            Path json = tempDir.resolve(extension + ".json");
            captureStdout(() -> Main.run(new String[]{"analyze", "--input", file.toString(),
                    "--json", json.toString(), "--keep-empty"}));
            String report = Files.readString(json);
            assertTrue(report.contains("\"type\": \"INT32\""));
            assertTrue(report.contains("\"sample\": {\n    \"rows\": 1"));
            assertFalse(report.contains("\"nulls\": 1"));
        }
    }

    @Test
    void analyzeWritesTableAndJsonAndHonoursColumnSelection() throws IOException {
        Path file = tempDir.resolve("people.csv");
        StringBuilder content = new StringBuilder("id,name,secret\n");
        for (int i = 0; i < 120; i++) {
            content.append(i).append(",name-").append(i % 4).append(",s").append(i).append('\n');
        }
        Files.writeString(file, content, StandardCharsets.UTF_8);
        Path out = tempDir.resolve("out");

        String printed = captureStdout(() -> Main.run(new String[]{
                "analyze",
                "--input", file.toString(),
                "--out", out.toString(),
                "--sample-rows", "100",
                "--windows", "1",
                "--columns", "id,name",
                "--top-k", "2"
        }));

        assertTrue(printed.contains("Column statistics"));
        Path jsonPath;
        try (var files = Files.list(out)) {
            jsonPath = files.filter(path -> path.getFileName().toString().startsWith("people.csv-"))
                    .filter(path -> path.toString().endsWith(".json")).findFirst().orElseThrow();
        }
        assertTrue(Files.exists(Path.of(jsonPath.toString().replaceFirst("\\.json$", ".txt"))));
        String json = Files.readString(jsonPath, StandardCharsets.UTF_8);
        assertTrue(json.contains("\"name\": \"id\""));
        assertTrue(json.contains("\"name\": \"name\""));
        assertFalse(json.contains("\"name\": \"secret\""));
    }

    @Test
    void analyzeAcceptsAnExplicitJsonPath() throws IOException {
        Path file = tempDir.resolve("numbers.csv");
        Files.writeString(file, "value\n1\n2\n3\n", StandardCharsets.UTF_8);
        Path json = tempDir.resolve("nested").resolve("numbers.json");

        captureStdout(() -> Main.run(new String[]{
                "analyze",
                "--input", file.toString(),
                "--json", json.toString(),
                "--sample-rows", "10",
                "--windows", "1"
        }));

        assertTrue(Files.exists(json));
        assertTrue(Files.readString(json, StandardCharsets.UTF_8).contains("\"columns\""));
    }

    @Test
    void unknownAnalyzeOptionIsRejected() throws IOException {
        try {
            Main.run(new String[]{"analyze", "--input", "x.csv", "--bogus"});
            throw new AssertionError("expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("--bogus"));
        }
    }

    private static String captureStdout(ThrowingRunnable action) throws IOException {
        PrintStream original = System.out;
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try {
            System.setOut(new PrintStream(buffer, true, StandardCharsets.UTF_8));
            assertEquals(0, action.run());
        } finally {
            System.setOut(original);
        }
        return buffer.toString(StandardCharsets.UTF_8);
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        int run() throws IOException;
    }
}
