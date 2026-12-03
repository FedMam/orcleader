package org.graphtreeheap.orcleader.table;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * An in-memory sample of a corpus table.
 *
 * <p>Samples are contiguous windows rather than random rows: random sampling on
 * a sorted or partitioned column produces a dictionary and delta distribution
 * that the real file does not have.
 */
public final class Table {

    private final List<Column> columns;
    private final Map<String, Column> byName;
    private final int rowCount;
    private final long sourceRowCount;

    private Table(List<Column> columns, int rowCount, long sourceRowCount) {
        this.columns = List.copyOf(columns);
        this.rowCount = rowCount;
        this.sourceRowCount = sourceRowCount;
        Map<String, Column> index = new LinkedHashMap<>();
        for (Column column : columns) {
            if (column.size() != rowCount) {
                throw new IllegalArgumentException(
                        "column " + column.name() + " has " + column.size() + " rows, expected " + rowCount);
            }
            if (index.put(column.name(), column) != null) {
                throw new IllegalArgumentException("duplicate column: " + column.name());
            }
        }
        this.byName = Map.copyOf(index);
    }

    public static Table of(List<Column> columns) {
        Objects.requireNonNull(columns, "columns");
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("table has no columns");
        }
        return new Table(columns, columns.get(0).size(), -1);
    }

    public static Table of(List<Column> columns, long sourceRowCount) {
        Objects.requireNonNull(columns, "columns");
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("table has no columns");
        }
        return new Table(columns, columns.get(0).size(), sourceRowCount);
    }

    public List<Column> columns() {
        return columns;
    }

    public Column column(String name) {
        Column column = byName.get(name);
        if (column == null) {
            throw new IllegalArgumentException("no column named " + name + "; available: " + byName.keySet());
        }
        return column;
    }

    public int rowCount() {
        return rowCount;
    }

    /**
     * Number of rows in the source file before sampling, or {@code -1} when the
     * reader could not determine it cheaply (CSV).
     */
    public long sourceRowCount() {
        return sourceRowCount;
    }

    public Table select(List<String> names) {
        List<Column> selected = new ArrayList<>(names.size());
        for (String name : names) {
            selected.add(column(name));
        }
        return new Table(selected, rowCount, sourceRowCount);
    }
}
