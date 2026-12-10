package org.graphtreeheap.orcleader.corpus;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ParquetTableReaderTest {
    @TempDir
    Path temp;

    @Test
    void projectionSkipsLargeUnselectedChunksAndKeepsFieldIndexes() throws IOException {
        Path file = temp.resolve("wide.parquet");
        var schema = MessageTypeParser.parseMessageType(
                "message wide { required binary payload; optional int32 id; }");
        try (var writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(file.toString()))
                .withType(schema).withConf(new Configuration()).build()) {
            writer.write(new SimpleGroupFactory(schema).newGroup()
                    .append("payload", "x".repeat(65_536)).append("id", 42));
        }
        var table = ParquetTableReader.read(file, new SampleSpec(1, 1), List.of("id"), 1024);
        assertEquals(1, table.columns().size());
        assertEquals(42, table.column("id").intValue(0));
        IOException error = assertThrows(IOException.class,
                () -> ParquetTableReader.read(file, new SampleSpec(1, 1), List.of(), 1024));
        assertTrue(error.getMessage().contains("row group exceeds"));
    }
}
