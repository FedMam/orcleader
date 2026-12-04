package org.graphtreeheap.orcleader.corpus;

import org.graphtreeheap.orcleader.table.Column;
import org.graphtreeheap.orcleader.table.ColumnType;
import org.graphtreeheap.orcleader.table.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CsvReaderTest {

    @TempDir
    Path temp;

    @Test
    void infersTypesAndNullsFromHeaderCsv() throws IOException {
        Path file = temp.resolve("sample.csv");
        Files.writeString(file, """
                id,amount,name,flag
                1,10.5,alpha,true
                2,20,beta,false
                3,,gamma,true
                4,30.25,"a,b",true
                """, StandardCharsets.UTF_8);

        Table table = CsvReader.read(file, CsvOptions.csv(), SampleSpec.of(100, 2));

        assertEquals(4, table.rowCount());
        assertEquals(4, table.columns().size());
        assertEquals(ColumnType.Kind.INT32, table.column("id").type().kind());
        assertEquals(ColumnType.Kind.DOUBLE, table.column("amount").type().kind());
        assertEquals(ColumnType.Kind.STRING, table.column("name").type().kind());
        assertEquals(ColumnType.Kind.BOOLEAN, table.column("flag").type().kind());

        assertEquals(2, table.column("id").intValue(1));
        assertTrue(table.column("amount").isNull(2));
        assertEquals("a,b", new String(table.column("name").bytesValue(3), StandardCharsets.UTF_8));
        assertTrue(table.column("flag").booleanValue(0));
    }

    @Test
    void infersDatesAndTimestampsAsUtcInstants() throws IOException {
        Path file = temp.resolve("times.csv");
        Files.writeString(file, """
                day,ts
                2016-01-01,2016-01-01 00:00:00
                2016-01-02,2016-01-01 00:00:01
                """, StandardCharsets.UTF_8);

        Table table = CsvReader.read(file, CsvOptions.csv(), SampleSpec.of(100, 1));

        assertEquals(ColumnType.Kind.DATE, table.column("day").type().kind());
        assertEquals(ColumnType.Kind.TIMESTAMP_MILLIS, table.column("ts").type().kind());
        assertEquals(java.time.LocalDate.of(2016, 1, 1).toEpochDay(),
                table.column("day").intValue(0));
        assertEquals(1_451_606_400_000L, table.column("ts").longValue(0));
        assertEquals(1_451_606_401_000L, table.column("ts").longValue(1));
    }

    @Test
    void tpcLayoutKeepsTrailingDelimiterFromBecomingAPhantomColumn() throws IOException {
        Path file = temp.resolve("lineitem.tbl");
        Files.writeString(file, """
                1|foo|10|
                2||20|
                3|bar|30|
                """, StandardCharsets.UTF_8);

        Table table = CsvReader.read(file, CsvOptions.tpc(), SampleSpec.of(100, 1));

        assertEquals(3, table.columns().size());
        assertEquals(3, table.rowCount());
        assertTrue(table.column("c1").isNull(1));
        assertEquals("bar", new String(table.column("c1").bytesValue(2), StandardCharsets.UTF_8));
    }

    @Test
    void samplesContiguousWindowsFromAcrossTheFile() throws IOException {
        Path file = temp.resolve("big.csv");
        StringBuilder content = new StringBuilder("value\n");
        for (int i = 0; i < 10_000; i++) {
            content.append(i).append('\n');
        }
        Files.writeString(file, content, StandardCharsets.UTF_8);

        // 2 windows x 10 rows each: one from the beginning and one from the
        // middle/end, never a random scatter of rows.
        Table table = CsvReader.read(file, CsvOptions.csv(), SampleSpec.of(20, 2));

        assertEquals(20, table.rowCount());
        Column values = table.column("value");
        int firstWindowMax = 0;
        for (int i = 0; i < 10; i++) {
            firstWindowMax = Math.max(firstWindowMax, values.intValue(i));
        }
        assertTrue(firstWindowMax < 5000, "first window should be near the beginning");
        assertTrue(values.intValue(19) > 4000, "second window should be far from the beginning");
    }
}
