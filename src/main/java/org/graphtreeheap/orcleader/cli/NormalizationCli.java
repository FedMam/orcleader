package org.graphtreeheap.orcleader.cli;

import org.graphtreeheap.orcleader.convert.OrcNormalization;
import org.graphtreeheap.orcleader.report.Json;
import java.io.IOException;
import java.nio.file.Path;

final class NormalizationCli {
    private NormalizationCli() { }
    static int run(String[] args) throws IOException {
        Path input = null, output = null; long bytes = 16L << 20; int rows = 16384; boolean json = false;
        for (int i = 1; i < args.length; i++) {
            String option = args[i];
            if (option.equals("--json")) { json = true; continue; }
            if (option.equals("--help") || option.equals("-h")) { System.out.println(usage()); return 0; }
            if (++i == args.length) throw new IllegalArgumentException("missing value for " + option);
            switch (option) {
                case "--input" -> { if (input != null) throw new IllegalArgumentException("one input required"); input = Path.of(args[i]); }
                case "--out" -> { if (output != null) throw new IllegalArgumentException("one output required"); output = Path.of(args[i]); }
                case "--max-stripe-payload-bytes" -> bytes = Long.parseLong(args[i]);
                case "--max-stripe-rows" -> rows = Integer.parseInt(args[i]);
                default -> throw new IllegalArgumentException("unknown normalization option: " + option);
            }
        }
        if (input == null || output == null) throw new IllegalArgumentException(usage());
        var result = OrcNormalization.normalize(input, output, bytes, rows);
        System.out.println(json ? Json.pretty(result) : "normalized and fully verified " + result.get("rows") + " rows; published " + output);
        return 0;
    }
    static String usage() {
        return "normalize-orc --input <source.orc> --out <new.orc> [--max-stripe-payload-bytes <n>] [--max-stripe-rows <n>] [--json]";
    }
}
