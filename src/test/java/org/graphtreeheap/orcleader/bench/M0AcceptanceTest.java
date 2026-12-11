package org.graphtreeheap.orcleader.bench;

import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.graphtreeheap.orcleader.corpus.SampleSpec;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * M0 acceptance: {@code mvn test} must leave a ground-truth matrix and a
 * human-readable summary under {@code target/}, and two identical runs must
 * measure identical bytes for every candidate.
 */
class M0AcceptanceTest {

    @Test
    void producesMatrixArtifactsAndStableBytes() throws IOException {
        Path work = Path.of(System.getProperty("basedir", "."), "target", "m0-acceptance");
        Files.createDirectories(work);
        Path input = work.resolve("input.csv");
        StringBuilder content = new StringBuilder("id,flag,name,amount\n");
        for (int i = 0; i < 1_000; i++) {
            content.append(i).append(',')
                    .append(i % 2 == 0).append(',')
                    .append("name-").append(i % 41).append(',')
                    .append(i * 0.25).append('\n');
        }
        Files.writeString(input, content, StandardCharsets.UTF_8);

        HarnessConfig config = new HarnessConfig(
                new SampleSpec(400, 2),
                List.of(Format.PARQUET, Format.ORC),
                List.of(new CodecSpec(CompressionCodecName.UNCOMPRESSED, -1),
                        new CodecSpec(CompressionCodecName.SNAPPY, -1)),
                List.of(new OrcCandidate(CompressionKind.SNAPPY,
                        OrcFile.EncodingStrategy.SPEED, OrcFile.CompressionStrategy.SPEED)),
                List.of(),
                work.resolve("scratch"),
                null,
                true);

        List<MatrixRow> first = new MatrixRunner(config).run(List.of(input));
        List<MatrixRow> second = new MatrixRunner(config).run(List.of(input));

        assertFalse(first.isEmpty());
        assertTrue(first.stream().allMatch(MatrixRow::ok), "every candidate should round-trip");
        assertEquals(first.size(), second.size());
        assertEquals(byteSizes(first), byteSizes(second),
                "two runs must measure identical bytes for every candidate");

        Path out = work.resolve("out");
        MatrixOutput.write(first, out);
        assertTrue(Files.size(out.resolve("matrix.csv")) > 0);
        assertTrue(Files.size(out.resolve("matrix.json")) > 0);
        String summary = Files.readString(out.resolve("summary.txt"), StandardCharsets.UTF_8);
        assertTrue(summary.contains("Diagnostic one-column matrix"));
        assertTrue(summary.contains("sum of one-column minima"));
        assertTrue(summary.contains("coverage: 4/4 columns"));
    }

    private static Map<String, Long> byteSizes(List<MatrixRow> rows) {
        Map<String, Long> sizes = new HashMap<>();
        for (MatrixRow row : rows) {
            String key = row.sampleWindow() + "|" + row.column() + "|" + row.format() + "|" + row.encoding()
                    + "|" + row.codec() + "|" + row.level();
            Long previous = sizes.put(key, row.fileBytes());
            assertNull(previous, "duplicate candidate key: " + key);
        }
        return sizes;
    }
}
