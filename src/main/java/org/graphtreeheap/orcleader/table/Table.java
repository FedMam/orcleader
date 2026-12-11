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
    private final List<Integer> windowStarts;
    private final List<SampleWindow> sampleWindows;

    private Table(List<Column> columns, int rowCount, long sourceRowCount, List<Integer> windowStarts) {
        this(columns, rowCount, sourceRowCount, windowStarts, null);
    }

    private Table(List<Column> columns, int rowCount, long sourceRowCount, List<Integer> windowStarts,
                  List<SampleWindow> sourceWindows) {
        this.columns = List.copyOf(columns);
        this.rowCount = rowCount;
        this.sourceRowCount = sourceRowCount;
        this.windowStarts = List.copyOf(windowStarts);
        if ((rowCount == 0) != windowStarts.isEmpty()
                || (rowCount > 0 && windowStarts.get(0) != 0)) {
            throw new IllegalArgumentException("sample windows must start at row zero");
        }
        int previous = -1;
        for (int start : windowStarts) {
            if (start <= previous || start >= rowCount) {
                throw new IllegalArgumentException("invalid sample window start: " + start);
            }
            previous = start;
        }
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
        List<SampleWindow> windows = new ArrayList<>();
        for (int i = 0; i < windowStarts.size(); i++) {
            int end = i + 1 < windowStarts.size() ? windowStarts.get(i + 1) : rowCount;
            windows.add(new SampleWindow(windowStarts.get(i), end - windowStarts.get(i), -1, -1, -1, "unknown"));
        }
        this.sampleWindows = sourceWindows == null ? List.copyOf(windows) : List.copyOf(sourceWindows);
    }

    public static Table of(List<Column> columns) {
        Objects.requireNonNull(columns, "columns");
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("table has no columns");
        }
        return of(columns, -1);
    }

    public static Table of(List<Column> columns, long sourceRowCount) {
        Objects.requireNonNull(columns, "columns");
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("table has no columns");
        }
        int rows = columns.get(0).size();
        return new Table(columns, rows, sourceRowCount, rows == 0 ? List.of() : List.of(0));
    }

    public static Table of(List<Column> columns, long sourceRowCount, List<Integer> windowStarts) {
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("table has no columns");
        }
        return new Table(columns, columns.get(0).size(), sourceRowCount, windowStarts);
    }

    /** Starting sample-row indexes of independently read contiguous windows. */
    public List<Integer> windowStarts() {
        return windowStarts;
    }

    public List<SampleWindow> sampleWindows() { return sampleWindows; }

    /** Attaches reproducible source coordinates without changing sampled values. */
    public Table withSampleWindows(List<SampleWindow> windows) {
        if (!windows.stream().map(SampleWindow::sampleStart).toList().equals(windowStarts)) {
            throw new IllegalArgumentException("source windows disagree with sample boundaries");
        }
        for (int i = 0; i < windows.size(); i++) {
            if (windows.get(i).rows() != sampleWindows.get(i).rows()) {
                throw new IllegalArgumentException("source window length disagrees with sample");
            }
        }
        return new Table(columns, rowCount, sourceRowCount, windowStarts, windows);
    }

    public Table window(int index) {
        int start = windowStarts.get(index);
        int end = index + 1 < windowStarts.size() ? windowStarts.get(index + 1) : rowCount;
        return of(columns.stream().map(column -> column.slice(start, end)).toList(), sourceRowCount);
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
        return new Table(selected, rowCount, sourceRowCount, windowStarts).withSampleWindows(sampleWindows);
    }
}
