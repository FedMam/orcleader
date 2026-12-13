package org.graphtreeheap.orcleader.report;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/** Publishes a complete report without truncating its source through a filesystem alias. */
public final class ReportFiles {
    private ReportFiles() { }
    public static void requireDistinct(Path input, Path output) throws IOException {
        if (Files.exists(output) && Files.isSameFile(input, output)) {
            throw new IOException("input and report output refer to the same file");
        }
    }
    public static void write(Path input, Path output, String contents) throws IOException {
        requireDistinct(input, output);
        Path target = output.toAbsolutePath();
        Files.createDirectories(target.getParent());
        Path temporary = Files.createTempFile(target.getParent(), ".report-", ".tmp");
        try {
            Files.writeString(temporary, contents);
            requireDistinct(input, output);
            Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(temporary); }
    }
}
