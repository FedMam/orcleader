package org.graphtreeheap.orcleader.corpus;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class CsvMemoryTest {
    @TempDir Path temp;

    @Test void enforcesBudgetAndProjectsLargeCsvWithinSmallHeap() throws Exception {
        Path input = temp.resolve("large.csv");
        try (var writer = Files.newBufferedWriter(input)) {
            writer.write("id,payload\n");
            String row = "1," + "x".repeat(65536) + "\n";
            for (int i = 0; i < 1024; i++) writer.write(row);
        }
        for (String mode : new String[]{"budget", "project", "selected"}) {
            Path log = temp.resolve(mode + ".log");
            Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-Xmx32m", "-cp", System.getProperty("java.class.path"), CsvMemoryProbe.class.getName(),
                    mode, input.toString()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
            try {
                assertTrue(process.waitFor(40, TimeUnit.SECONDS), "CSV probe timed out: " + mode);
                assertEquals(0, process.exitValue(), () -> readLog(log));
            } finally { process.destroyForcibly(); }
        }
    }

    private static String readLog(Path path) {
        try { return Files.readString(path); }
        catch (java.io.IOException e) { throw new java.io.UncheckedIOException(e); }
    }
}
