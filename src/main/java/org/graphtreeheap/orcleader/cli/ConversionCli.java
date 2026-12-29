package org.graphtreeheap.orcleader.cli;

import org.graphtreeheap.orcleader.convert.*;
import org.graphtreeheap.orcleader.report.Json;
import java.io.IOException;
import java.nio.file.Path;

final class ConversionCli {
    private ConversionCli() { }
    static int run(String[] args) throws IOException {
        boolean verify = args[0].equals("verify"), json = false, onlyIfSmaller = false;
        Path plan = null, input = null, output = null, schema = null;
        var defaults = ConversionOptions.defaults();
        long group = defaults.maxGroupBytes(), decode = defaults.maxDecodeGroupBytes(); int chunks = defaults.maxColumnChunks();
        for (int i = 1; i < args.length; i++) {
            String option = args[i];
            if (option.equals("--json")) { json = true; continue; }
            if (option.equals("--only-if-smaller")) { if (verify) throw new IllegalArgumentException("--only-if-smaller is a convert option"); onlyIfSmaller = true; continue; }
            if (option.equals("--help") || option.equals("-h")) { System.out.print(usage()); return 0; }
            if (i + 1 == args.length) throw new IllegalArgumentException("missing value for " + option);
            String value = args[++i];
            switch (option) {
                case "--plan" -> { if (plan != null) throw new IllegalArgumentException("one plan is required"); plan = Path.of(value); }
                case "--input" -> { if (input != null) throw new IllegalArgumentException("one input is allowed"); input = Path.of(value); }
                case "--out" -> { if (verify || output != null) throw new IllegalArgumentException("use --file for verify; one output is allowed"); output = Path.of(value); }
                case "--file" -> { if (!verify || output != null) throw new IllegalArgumentException("use --out for convert; one file is allowed"); output = Path.of(value); }
                case "--csv-schema" -> schema = Path.of(value);
                case "--max-group-bytes" -> group = Long.parseLong(value);
                case "--max-decode-group-bytes" -> decode = Long.parseLong(value);
                case "--max-column-chunks" -> chunks = Integer.parseInt(value);
                default -> throw new IllegalArgumentException("unknown conversion option: " + option);
            }
        }
        if (plan == null || output == null) throw new IllegalArgumentException(usage());
        var options = new ConversionOptions(group, decode, chunks, schema);
        if (onlyIfSmaller) {
            var result = ConditionalConversion.convert(plan, input, output, options);
            System.out.print(json ? Json.pretty(result) : result.get("status") + "; output published: " + result.get("outputPublished") + "\n");
            return 0;
        }
        if (org.graphtreeheap.orcleader.plan.OrcPlanIO.isOrc(plan)) {
            var report = verify ? OrcConversion.verify(plan, input, output, options) : OrcConversion.convert(plan, input, output, options);
            System.out.print(json ? Json.pretty(report) : "verified full ORC input: " + report.get("rows") + " rows, " + report.get("fileBytes")
                    + " bytes; baseline: " + report.get("baselineBytes") + "; saved: " + report.get("savedVsBaselineBytes")
                    + " bytes; reduced: " + report.get("reducedVsBaseline") + "\n");
            if (!verify && !json) System.out.println("published " + output);
            return 0;
        }
        var result = verify ? ParquetConversion.verify(plan, input, output, options) : ParquetConversion.convert(plan, input, output, options);
        System.out.print(json ? Json.pretty(result.toMap()) : result.summary());
        if (!verify && !json) System.out.println("published " + output);
        return 0;
    }
    static String usage() {
        return """
                convert --plan <plan.json> --out <new.parquet|new.orc> [--input <source>]
                verify  --plan <plan.json> --file <result.parquet|result.orc> [--input <source>]
                  --csv-schema <json>              required explicit STRING/nullability schema for CSV
                  --max-group-bytes <n>            retained output row-group payload (default 67108864)
                  --max-decode-group-bytes <n>     Parquet decoded group / ORC stored stripe limit (default 134217728)
                  --max-column-chunks <n>          bounded footer cardinality (default 16384)
                  --json                          full verification and size report to stdout
                  --only-if-smaller               convert only: publish a verified smaller same-format file, otherwise keep the source
                Both commands perform full data verification and measure a format-specific full uncompressed baseline. The plan selects the output format.
                Existing output paths are never replaced. Page/dictionary sizes are soft writer targets.
                """;
    }
}
