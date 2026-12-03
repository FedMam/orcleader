package org.graphtreeheap.orcleader.bench;

import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.graphtreeheap.orcleader.corpus.SampleSpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MatrixRunnerTest {

    @TempDir
    Path temp;

    @Test
    void writesVerifiedMatrixAndAllThreeOutputShapes() throws IOException {
        Path csv = temp.resolve("input.csv");
        StringBuilder content = new StringBuilder("id,name,amount\n");
        for (int i = 0; i < 500; i++) {
            content.append(i).append(",name-").append(i % 23).append(',').append(i * 0.5).append('\n');
        }
        Files.writeString(csv, content, StandardCharsets.UTF_8);

        HarnessConfig config = new HarnessConfig(
                new SampleSpec(200, 1),
                List.of(Format.PARQUET, Format.ORC),
                List.of(new CodecSpec(CompressionCodecName.UNCOMPRESSED, -1),
                        new CodecSpec(CompressionCodecName.SNAPPY, -1)),
                List.of(new OrcCandidate(CompressionKind.SNAPPY,
                        OrcFile.EncodingStrategy.SPEED, OrcFile.CompressionStrategy.SPEED)),
                List.of("id"),
                temp.resolve("scratch"),
                null,
                true);

        List<MatrixRow> rows = new MatrixRunner(config).run(List.of(csv));

        assertFalse(rows.isEmpty(), "matrix should contain measurements");
        for (MatrixRow row : rows) {
            assertTrue(row.ok(), "candidate failed: " + row);
            assertTrue(row.fileBytes() > 0, "no bytes measured for " + row);
            assertTrue(row.verified(), "round-trip was not verified for " + row);
            assertTrue(row.writeNanos() > 0, "no write time measured for " + row);
            assertTrue(row.readNanos() > 0, "no read time measured for " + row);
            assertEquals("id", row.column());
        }
        assertTrue(rows.stream().anyMatch(row -> "PARQUET".equals(row.format())));
        assertTrue(rows.stream().anyMatch(row -> "ORC".equals(row.format())));

        Path out = temp.resolve("out");
        MatrixOutput.write(rows, out);

        assertTrue(Files.size(out.resolve("matrix.csv")) > 0);
        assertTrue(Files.size(out.resolve("matrix.json")) > 0);
        String summary = Files.readString(out.resolve("summary.txt"), StandardCharsets.UTF_8);
        assertTrue(summary.contains("Ground-truth matrix"));
        assertTrue(summary.contains("id"));

        String matrix = Files.readString(out.resolve("matrix.csv"), StandardCharsets.UTF_8);
        assertEquals(rows.size() + 1, matrix.lines().count(), "one header plus one line per row");
    }
}
