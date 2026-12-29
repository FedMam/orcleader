package org.graphtreeheap.orcleader.convert;

import org.graphtreeheap.orcleader.plan.*;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;

/** Explicit same-format optimization: only publish a fully verified smaller candidate. */
public final class ConditionalConversion {
    private ConditionalConversion() { }
    public static Map<String, Object> convert(Path planPath, Path override, Path output, ConversionOptions options) throws IOException {
        boolean orc = OrcPlanIO.isOrc(planPath);
        String format = orc ? "orc" : "parquet";
        Path input = override != null ? override : Path.of(orc ? OrcPlanIO.read(planPath).source().path() : PlanIO.read(planPath).source().path());
        if (!input.getFileName().toString().toLowerCase(Locale.ROOT).endsWith("." + format)) throw new IOException("--only-if-smaller requires the same input/output format");
        if (Files.exists(output, LinkOption.NOFOLLOW_LINKS)) throw new IOException("output already exists");
        var identity = ParquetConversion.Identity.capture(input);
        Path parent = output.toAbsolutePath().getParent(); Files.createDirectories(parent);
        Path target = parent.toRealPath().resolve(output.getFileName()), directory = Files.createTempDirectory(parent, ".orcleader-");
        try {
            Path candidate = directory.resolve("candidate." + format);
            var report = orc ? OrcConversion.convert(planPath, input, candidate, options) : ParquetConversion.convert(planPath, input, candidate, options).toMap();
            identity.unchanged(input);
            if (Files.size(candidate) < identity.bytes()) {
                Files.createLink(target, candidate);
                var published = new LinkedHashMap<>(report); published.put("outputPublished", true); return published;
            }
            var kept = new LinkedHashMap<String, Object>(); kept.put("status", "kept-source"); kept.put("outputPublished", false);
            kept.put("source", input.toRealPath().toString()); kept.put("sourceSha256", identity.sha()); kept.put("sourceBytes", identity.bytes());
            kept.put("rows", report.get("rows")); kept.put("verifiedCandidate", report);
            return kept;
        } finally { ParquetConversion.remove(directory); }
    }
}
