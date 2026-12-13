package org.graphtreeheap.orcleader.corpus;

/**
 * Text corpus dialect.
 *
 * @param delimiter             field delimiter
 * @param header                first line names the columns
 * @param emptyAsNull           empty field means NULL (the TPC convention)
 * @param dropTrailingDelimiter TPC-H/TPC-DS lines end with a delimiter, which
 *                              would otherwise produce one phantom empty column
 */
public record CsvOptions(char delimiter, boolean header, boolean emptyAsNull,
                         boolean dropTrailingDelimiter) {

    public java.util.Map<String, Object> toMap() {
        return java.util.Map.of("delimiter", String.valueOf(delimiter), "header", header,
                "emptyAsNull", emptyAsNull, "dropTrailingDelimiter", dropTrailingDelimiter);
    }

    public static CsvOptions forPath(java.nio.file.Path path) {
        String name = path.getFileName().toString().toLowerCase(java.util.Locale.ROOT);
        if (name.endsWith(".tbl") || name.endsWith(".dat")) {
            return tpc();
        }
        return name.endsWith(".tsv") ? delimited('\t', true) : csv();
    }

    public static CsvOptions csv() {
        return new CsvOptions(',', true, true, false);
    }

    public static CsvOptions tpc() {
        return new CsvOptions('|', false, true, true);
    }

    public static CsvOptions delimited(char delimiter, boolean header) {
        return new CsvOptions(delimiter, header, true, delimiter == '|');
    }
}
