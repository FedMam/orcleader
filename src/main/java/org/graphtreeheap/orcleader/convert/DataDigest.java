package org.graphtreeheap.orcleader.convert;

import org.graphtreeheap.orcleader.plan.ParquetPlan;
import org.graphtreeheap.orcleader.table.Table;
import java.io.IOException;
import java.security.*;
import java.util.*;

/** Full decoded column streams, framed by null marker and byte length; independent of batch boundaries. */
final class DataDigest {
    private final long expectedRows;
    private final List<ParquetPlan.Field> schema;
    private final MessageDigest[] columns;
    private long rows;
    DataDigest(ParquetPlan plan) {
        this(plan.source(), plan.schema());
    }
    DataDigest(ParquetPlan.Source source, List<ParquetPlan.Field> schema) {
        this.expectedRows = source.rows(); this.schema = List.copyOf(schema);
        columns = new MessageDigest[schema.size()];
        try { for (int c = 0; c < columns.length; c++) columns[c] = MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
    void accept(Table batch) throws IOException {
        if (batch.columns().size() != columns.length || batch.rowCount() > expectedRows - rows) throw new IOException("unexpected schema/row count");
        for (int c = 0; c < columns.length; c++) {
            var column = batch.columns().get(c); var field = schema.get(c); var hash = columns[c];
            if (!column.name().equals(field.name()) || !column.type().equals(field.type().columnType())) throw new IOException("decoded schema mismatch: " + field.name());
            for (int row = 0; row < batch.rowCount(); row++) {
                hash.update((byte) (column.isNull(row) ? 0 : 1));
                if (column.isNull(row)) continue;
                switch (column.type().kind()) {
                    case BOOLEAN -> hash.update((byte) (column.booleanValue(row) ? 1 : 0));
                    case INT32, DATE -> number(hash, column.intValue(row), 4);
                    case INT64, TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> number(hash, column.longValue(row), 8);
                    case FLOAT -> number(hash, Float.floatToRawIntBits(column.floatValue(row)), 4);
                    case DOUBLE -> number(hash, Double.doubleToRawLongBits(column.doubleValue(row)), 8);
                    case STRING, BINARY, DECIMAL -> { byte[] bytes = column.bytesValue(row); number(hash, bytes.length, 4); hash.update(bytes); }
                }
            }
        }
        rows += batch.rowCount();
    }
    Result finish() throws IOException {
        if (rows != expectedRows) throw new IOException("decoded row count differs from the plan");
        return new Result(rows, Arrays.stream(columns).map(d -> HexFormat.of().formatHex(d.digest())).toList());
    }
    private static void number(MessageDigest hash, long value, int bytes) {
        for (int b = bytes - 1; b >= 0; b--) hash.update((byte) (value >>> (8 * b)));
    }
    record Result(long rows, List<String> columnSha256) { }
}
