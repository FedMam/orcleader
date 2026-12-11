package org.graphtreeheap.orcleader.corpus;

import org.graphtreeheap.orcleader.bench.OracleInput;
import org.graphtreeheap.orcleader.table.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class CsvFullScanTest {
    @TempDir Path temp;

    @Test void preservesQuotedUnicodeAndNullsAcrossByteBoundaries() throws Exception {
        Path file = temp.resolve("quoted.csv");
        String payload = "текст,\"" + "x".repeat(65536);
        try (var writer = Files.newBufferedWriter(file)) {
            writer.write("id,payload,nullable\r\n");
            for (int i = 0; i < 80; i++) {
                writer.write(i + ",\"" + (payload + i).replace("\"", "\"\"") + "\","
                        + (i % 3 == 0 ? "" : "value") + "\r\n");
            }
        }
        List<Table> batches = new ArrayList<>();
        CorpusIO.scan(file, List.of("payload", "nullable"), null, batches::add);
        assertTrue(batches.size() > 1, "large strings should flush before the row count limit");
        int row = 0;
        for (Table batch : batches) {
            assertEquals(List.of("payload", "nullable"), batch.columns().stream().map(c -> c.name()).toList());
            assertTrue(batch.columns().stream().mapToLong(c -> c.payloadBytes()).sum() <= 4L * 1024 * 1024);
            for (int i = 0; i < batch.rowCount(); i++, row++) {
                assertEquals(payload + row, new String(batch.column("payload").bytesValue(i), StandardCharsets.UTF_8));
                assertEquals(row % 3 == 0, batch.column("nullable").isNull(i));
            }
        }
        assertEquals(80, row);
    }

    @Test void rejectsExcessRowsAndPayloadBeforeRetainingAFullBatch() throws Exception {
        Path file = temp.resolve("tiny.csv");
        Files.writeString(file, "id\n1\n2\n3\n");
        assertTrue(assertThrows(IOException.class, () -> OracleInput.read(file, null, 2, 100000))
                .getMessage().contains("budget"));
        assertTrue(assertThrows(IOException.class, () -> OracleInput.read(file, null, 10, 64))
                .getMessage().contains("budget"));
    }

    @Test void handlesHeaderlessTpcAndStandaloneCarriageReturns() throws Exception {
        Path file = temp.resolve("rows.tbl");
        Files.writeString(file, "1|\"a|b\"|\r2||\r3|text|");
        Table table = OracleInput.read(file, CsvOptions.tpc(), 10, 100000);
        assertEquals(3, table.rowCount());
        assertEquals(2, table.columns().size());
        assertEquals("a|b", new String(table.column("c1").bytesValue(0), StandardCharsets.UTF_8));
        assertTrue(table.column("c1").isNull(1));
        assertEquals("text", new String(table.column("c1").bytesValue(2), StandardCharsets.UTF_8));
    }

    @Test void boundsSingleRecordBeforeUnboundedReadLineAllocation() throws Exception {
        Path file = temp.resolve("too-long.csv");
        try (var writer = Files.newBufferedWriter(file)) {
            writer.write("payload\n");
            String chunk = "x".repeat(65536);
            for (int i = 0; i < 32; i++) writer.write(chunk);
        }
        var error = assertThrows(IOException.class, () -> CorpusIO.scan(file, List.of(), null, batch -> {
            fail("oversized record should be rejected before reaching the consumer");
        }));
        assertTrue(error.getMessage().contains("decoder limit"), error.toString());
    }
}
