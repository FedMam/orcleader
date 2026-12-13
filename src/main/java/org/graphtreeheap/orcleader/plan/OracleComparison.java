package org.graphtreeheap.orcleader.plan;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.math.BigInteger;

/** Evaluation only: oracle measurements never influence planner selection. */
final class OracleComparison {
    private OracleComparison() { }
    static ParquetPlan.Comparison compare(ParquetPlan plan, Path path) throws IOException {
        JsonNode oracle = PlanIO.readJson(path);
        if (!oracle.path("schemaVersion").isIntegralNumber() || !oracle.path("schemaVersion").canConvertToInt()
                || oracle.path("schemaVersion").intValue() != 1 || !"whole-table-file".equals(oracle.path("measurementScope").asText())
                || !plan.source().sha256().equals(oracle.path("source").path("sha256").asText())
                || plan.source().rows() != oracle.path("rows").asLong(-1)) throw new IOException("oracle source/version does not match the plan");
        if (plan.source().csvOptions() != null && !PlanIO.json().valueToTree(plan.source().csvOptions().toMap())
                .equals(oracle.path("effectiveCsvOptions"))) throw new IOException("oracle CSV options are missing or differ from the plan");
        String version = oracle.path("environment").path("parquet").asText();
        if (!version.equals(plan.versions().get("parquet"))) throw new IOException("oracle Parquet version mismatch");
        for (var codec : plan.settings().codecs()) {
            String library = switch (codec.codec()) {
                case SNAPPY -> "snappy";
                case GZIP -> "gzip";
                case ZSTD -> "zstd";
                case LZ4, LZ4_RAW -> "lz4";
                default -> null;
            };
            if (library != null && !oracle.path("environment").path("codecLibraries").path(library).asText()
                    .equals(plan.versions().get("codecLibraries." + library))) throw new IOException("oracle codec version mismatch: " + library);
        }
        JsonNode fields = oracle.path("columns");
        if (fields.size() != plan.schema().size()) throw new IOException("oracle schema mismatch");
        for (int i = 0; i < fields.size(); i++) {
            var field = plan.schema().get(i);
            if (!field.name().equals(fields.get(i).path("name").asText())
                    || !field.type().columnType().toString().equals(fields.get(i).path("type").asText())) {
                throw new IOException("oracle schema mismatch");
            }
        }
        var selected = plan.selected();
        var target = new ArrayList<String>();
        for (var c : selected.columns()) target.add(c.selected().toString());
        JsonNode format = null;
        for (JsonNode f : oracle.path("formats")) if ("PARQUET".equals(f.path("format").asText())) format = f;
        if (format == null) throw new IOException("oracle contains no Parquet measurements");
        var space = oracle.path("candidateSpace").path("parquet");
        if (!space.isArray() || space.size() != selected.columns().size()) throw new IOException("oracle candidate space mismatch");
        List<Set<String>> choices = new ArrayList<>();
        BigInteger expected = BigInteger.ONE;
        for (int i = 0; i < space.size(); i++) {
            var candidates = new HashSet<String>();
            if (!space.get(i).isArray()) throw new IOException("invalid oracle candidate space");
            for (JsonNode candidate : space.get(i)) {
                if (!candidate.isTextual() || !candidates.add(candidate.textValue())) throw new IOException("duplicate/invalid oracle candidate");
            }
            if (candidates.isEmpty()) throw new IOException("empty oracle candidate space");
            choices.add(candidates);
            expected = expected.multiply(BigInteger.valueOf(candidates.size()));
        }
        var layouts = new HashSet<String>();
        if (!oracle.path("candidateSpace").path("layouts").isArray()) throw new IOException("invalid oracle layouts");
        for (JsonNode layout : oracle.path("candidateSpace").path("layouts")) {
            if (!layouts.add(layoutId(layout))) throw new IOException("duplicate oracle layout");
        }
        if (layouts.isEmpty()) throw new IOException("empty oracle layouts");
        expected = expected.multiply(BigInteger.valueOf(layouts.size()));
        long declared = integer(format.path("declaredCandidates"));
        if (declared != expected.min(BigInteger.valueOf(Long.MAX_VALUE)).longValue()) throw new IOException("oracle declared space size mismatch");
        Long actual = null;
        long successful = 0, measuredMinimum = Long.MAX_VALUE;
        Set<Key> measured = new HashSet<>();
        if (!format.path("measurements").isArray()) throw new IOException("missing oracle measurements");
        for (JsonNode row : format.path("measurements")) {
            String layout = layoutId(row.path("layout"));
            var configuration = new ArrayList<String>();
            if (!row.path("configuration").isArray()) throw new IOException("invalid oracle configuration");
            for (JsonNode candidate : row.path("configuration")) configuration.add(candidate.asText());
            if (!layouts.contains(layout) || configuration.size() != choices.size()) throw new IOException("oracle measurement outside declared space");
            for (int i = 0; i < choices.size(); i++) {
                if (!choices.get(i).contains(configuration.get(i))) throw new IOException("oracle measurement outside declared space");
            }
            if (!measured.add(new Key(layout, List.copyOf(configuration)))) throw new IOException("duplicate oracle measurement");
            if (row.path("verified").asBoolean() && "ok".equals(row.path("status").asText())) {
                long bytes = integer(row.path("fileBytes"));
                if (bytes < 12) throw new IOException("invalid oracle file size");
                successful++; measuredMinimum = Math.min(measuredMinimum, bytes);
                if (layout.equals(selected.id()) && configuration.equals(target)) actual = bytes;
            }
        }
        if (integer(format.path("attemptedCandidates")) != measured.size()
                || integer(format.path("successfulCandidates")) != successful) throw new IOException("inconsistent oracle counters");
        boolean complete = format.path("complete").asBoolean();
        if (complete) {
            if (!expected.equals(BigInteger.valueOf(measured.size())) || successful != measured.size()) throw new IOException("incomplete oracle coverage");
            if (measuredMinimum != integer(format.path("oracleBytes"))) throw new IOException("oracle minimum mismatch");
            for (int i = 0; i < choices.size(); i++) {
                var planned = new HashSet<String>();
                for (var c : selected.columns().get(i).alternatives()) planned.add(c.candidate().toString());
                if (!choices.get(i).equals(planned)) throw new IOException("oracle candidate space mismatch");
            }
            if (!layouts.equals(new HashSet<>(plan.layouts().stream().map(ParquetPlan.LayoutResult::id).toList()))) {
                throw new IOException("oracle layout space mismatch");
            }
        }
        Long minimum = complete && format.path("oracleBytes").isIntegralNumber() ? format.path("oracleBytes").longValue() : null;
        if (actual == null) return new ParquetPlan.Comparison("selected-configuration-not-measured", minimum, null, null, null, complete);
        if (actual < 12) throw new IOException("invalid oracle selected file size");
        if ("full-input".equals(selected.validation().scope()) && actual != selected.validation().actualBytes()) {
            throw new IOException("oracle and current writer disagree on the selected configuration size");
        }
        return new ParquetPlan.Comparison(complete ? "complete-oracle" : "partial-oracle", minimum, actual,
                Math.abs((double) selected.predicted().totalBytes() - actual) / actual,
                minimum == null ? null : ((double) actual - minimum) / minimum, complete);
    }
    private record Key(String layout, List<String> configuration) { }

    private static long integer(JsonNode value) throws IOException {
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0) throw new IOException("invalid oracle integer");
        return value.longValue();
    }
    private static String layoutId(JsonNode layout) throws IOException {
        try {
            long rows = integer(layout.path("rowGroupRows")), page = integer(layout.path("pageBytes")), dictionary = integer(layout.path("dictionaryBytes"));
            return new ParquetLayout(Math.toIntExact(rows), Math.toIntExact(page), Math.toIntExact(dictionary)).id();
        } catch (IllegalArgumentException | ArithmeticException e) { throw new IOException("invalid oracle layout", e); }
    }

}
