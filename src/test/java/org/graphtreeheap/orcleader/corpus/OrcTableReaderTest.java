package org.graphtreeheap.orcleader.corpus;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OrcTableReaderTest {
    @TempDir
    Path temp;

    @Test
    void projectsAColumnAfterAnUnselectedPayload() throws IOException {
        Path file = temp.resolve("wide.orc");
        TypeDescription schema = TypeDescription.createStruct()
                .addField("payload", TypeDescription.createString())
                .addField("id", TypeDescription.createLong());
        try (Writer writer = OrcFile.createWriter(new org.apache.hadoop.fs.Path(file.toString()),
                OrcFile.writerOptions(new Configuration()).setSchema(schema))) {
            VectorizedRowBatch batch = schema.createRowBatch();
            ((org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector) batch.cols[0])
                    .setVal(0, new byte[65_536]);
            ((org.apache.hadoop.hive.ql.exec.vector.LongColumnVector) batch.cols[1]).vector[0] = 42;
            batch.size = 1;
            writer.addRowBatch(batch);
        }
        var table = OrcTableReader.read(file, new SampleSpec(1, 1), List.of("id"));
        assertEquals(1, table.columns().size());
        assertEquals(42, table.column("id").longValue(0));
    }

    @Test
    void externalInstantsAndWallClocksAreIndependentOfTheJvmZone() throws IOException {
        TimeZone original = TimeZone.getDefault();
        try {
            for (TypeDescription type : List.of(TypeDescription.createTimestamp(),
                    TypeDescription.createTimestampInstant())) {
                Path file = temp.resolve(type.getCategory() + ".orc");
                writeTimestamp(file, type, 1_704_067_200_123L, 123_456_000);
                for (String zone : List.of("UTC", "Europe/Moscow", "Asia/Tokyo", "America/New_York")) {
                    TimeZone.setDefault(TimeZone.getTimeZone(zone));
                    assertEquals(1_704_067_200_123_456L,
                            OrcTableReader.read(file, new SampleSpec(10, 1), List.of())
                                    .column("ts").longValue(0), type + " in " + zone);
                }
            }
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    void harnessDoesNotConvertThroughADaylightSavingGap() throws IOException {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
            long millis = java.time.Instant.parse("2024-03-10T02:30:00Z").toEpochMilli();
            var column = org.graphtreeheap.orcleader.table.Column.longs("ts",
                    org.graphtreeheap.orcleader.table.ColumnType.timestampMillis(),
                    new long[]{millis}, new java.util.BitSet());
            Path file = temp.resolve("gap.orc");
            org.graphtreeheap.orcleader.bench.OrcColumnWriter.write(file, column,
                    org.graphtreeheap.orcleader.bench.OrcColumnWriter.defaultCandidate());
            assertEquals(column, OrcTableReader.read(file, new SampleSpec(1, 1), List.of()).column("ts"));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    void rejectsNanosecondsRatherThanTruncatingThem() throws IOException {
        Path file = temp.resolve("nanoseconds.orc");
        writeTimestamp(file, TypeDescription.createTimestamp(), 1_704_067_200_123L, 123_456_789);
        IOException error = assertThrows(IOException.class,
                () -> OrcTableReader.read(file, new SampleSpec(10, 1), List.of()));
        assertTrue(error.getMessage().contains("precision"));
    }

    private static void writeTimestamp(Path file, TypeDescription type, long millis, int nanos)
            throws IOException {
        TypeDescription schema = TypeDescription.createStruct().addField("ts", type);
        try (Writer writer = OrcFile.createWriter(new org.apache.hadoop.fs.Path(file.toString()),
                OrcFile.writerOptions(new Configuration()).setSchema(schema).useUTCTimestamp(true))) {
            VectorizedRowBatch batch = schema.createRowBatch();
            TimestampColumnVector vector = (TimestampColumnVector) batch.cols[0];
            vector.time[0] = millis;
            vector.nanos[0] = nanos;
            batch.size = 1;
            writer.addRowBatch(batch);
        }
    }
}
