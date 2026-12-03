package org.graphtreeheap.orcleader.bench;

/** Output format under test. */
public enum Format {
    PARQUET, ORC;

    public static Format parse(String text) {
        return switch (text.trim().toLowerCase(java.util.Locale.ROOT)) {
            case "parquet", "pq" -> PARQUET;
            case "orc" -> ORC;
            default -> throw new IllegalArgumentException("unknown format: " + text);
        };
    }
}
