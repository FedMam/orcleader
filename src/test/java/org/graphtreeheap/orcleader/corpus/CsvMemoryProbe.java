package org.graphtreeheap.orcleader.corpus;

import org.graphtreeheap.orcleader.bench.OracleInput;
import org.graphtreeheap.orcleader.profile.FullScanProfiler;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/** Runs in a small heap so regressions fail without exhausting the test runner. */
public final class CsvMemoryProbe {
    public static void main(String[] args) throws Exception {
        Path path = Path.of(args[1]);
        if (args[0].equals("budget")) {
            try {
                OracleInput.read(path, null, 10, 1024);
                throw new AssertionError("oversized input was accepted");
            } catch (IOException expected) {
                if (!expected.getMessage().contains("budget")) throw expected;
            }
        } else {
            String name = args[0].equals("selected") ? "payload" : "id";
            var result = FullScanProfiler.scan(path, List.of(name), null, 1, 8);
            var columns = (Map<?, ?>) result.get("columns");
            var id = (Map<?, ?>) columns.get(name);
            if (!Long.valueOf(1024).equals(result.get("rows"))
                    || !Long.valueOf(1).equals(id.get("distinct")) || columns.size() != 1) {
                throw new AssertionError("incorrect projected full scan: " + result);
            }
        }
    }
}
