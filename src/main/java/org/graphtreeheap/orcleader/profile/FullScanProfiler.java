package org.graphtreeheap.orcleader.profile;

import org.graphtreeheap.orcleader.corpus.CorpusIO;
import org.graphtreeheap.orcleader.corpus.CsvOptions;
import org.graphtreeheap.orcleader.table.Column;
import java.io.IOException;
import java.nio.file.Path;
import java.util.*;

/** Full-source cardinality and dictionary growth, bounded independently of source row count. */
public final class FullScanProfiler {
    private FullScanProfiler() { }

    public static Map<String, Object> scan(Path path, List<String> columns, CsvOptions csv,
                                          int maxEntries, long maxKeyBytes) throws IOException {
        if (maxEntries < 0 || maxKeyBytes < 0) throw new IllegalArgumentException("negative scan budget");
        Map<String, State> states = new LinkedHashMap<>();
        long[] rows = {0};
        CorpusIO.scan(path, columns, csv, batch -> {
            for (Column column : batch.columns()) {
                State state = states.computeIfAbsent(column.name(), key -> new State());
                int limit = maxEntries / batch.columns().size();
                long byteLimit = maxKeyBytes / batch.columns().size();
                for (int row = 0; row < column.size(); row++) state.add(column, row, limit, byteLimit);
            }
            rows[0] += batch.rowCount();
        });
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("scope", "full-source");
        result.put("complete", true);
        result.put("rows", rows[0]);
        result.put("maxExactEntriesTotal", maxEntries);
        result.put("maxRetainedKeyBytesTotal", maxKeyBytes);
        result.put("hllRegistersPerColumn", HyperLogLog.REGISTERS);
        result.put("hllRelativeStandardError", new HyperLogLog().relativeError());
        result.put("dictionaryBytesMeaning", "distinct logical key payload bytes; excludes encoding overhead; lower bound after exact budget exhaustion");
        result.put("csvSemantics", "decoded tokens; no sample-inferred numeric coercion");
        Map<String, Object> profiles = new LinkedHashMap<>();
        states.forEach((name, state) -> profiles.put(name, state.result()));
        result.put("columns", profiles);
        return result;
    }

    private static final class State {
        private Set<ValueKey> exact = new HashSet<>();
        private final HyperLogLog hll = new HyperLogLog();
        private final List<Map<String, Object>> growth = new ArrayList<>();
        private long rows, nulls, keyBytes, retainedEntries;
        private String exhaustion = "";

        void add(Column column, int row, int limit, long byteLimit) {
            rows++;
            if (column.isNull(row)) nulls++;
            else {
                ValueKey key = ValueKey.of(column, row);
                hll.add(key.hash64());
                if (exact != null && !exact.contains(key)) {
                    long bytes = key.kind() == ValueKey.BYTES ? key.bytesValue().length : 8;
                    if (exact.size() >= limit || bytes > byteLimit - keyBytes) {
                        exhaustion = exact.size() >= limit ? "entry-limit" : "key-byte-limit";
                        retainedEntries = exact.size();
                        exact = null;
                    } else {
                        exact.add(key);
                        keyBytes += bytes;
                    }
                }
            }
            // Powers of two bound the history to at most 63 checkpoints per column.
            if ((rows & (rows - 1)) == 0) growth.add(point());
        }

        Map<String, Object> point() {
            return Map.of("rows", rows, "distinct", exact == null ? hll.estimate() : (long) exact.size(),
                    "distinctExact", exact != null, "dictionaryKeyBytesLowerBound", keyBytes);
        }

        Map<String, Object> result() {
            Map<String, Object> result = new LinkedHashMap<>(point());
            result.put("nulls", nulls);
            result.put("budgetExhausted", exhaustion);
            result.put("retainedExactEntries", exact == null ? 0 : exact.size());
            result.put("exactEntriesAtExhaustion", retainedEntries);
            List<Map<String, Object>> points = new ArrayList<>(growth);
            if (points.isEmpty() || !points.get(points.size() - 1).get("rows").equals(rows)) points.add(point());
            result.put("growth", points);
            return result;
        }
    }
}
