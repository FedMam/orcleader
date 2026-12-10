package org.graphtreeheap.orcleader.report;

import org.graphtreeheap.orcleader.corpus.SampleSpec;
import org.graphtreeheap.orcleader.profile.AnalyzeConfig;
import org.graphtreeheap.orcleader.profile.Order;
import org.graphtreeheap.orcleader.profile.ProfileRunner;
import org.graphtreeheap.orcleader.profile.ProfilerConfig;
import org.graphtreeheap.orcleader.profile.TableProfile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProfileOutputTest {

    @TempDir
    Path tempDir;

    @Test
    void sameBasenameInDifferentDirectoriesKeepsBothReports() throws IOException {
        Path first = Files.createDirectories(tempDir.resolve("a")).resolve("data.csv");
        Path second = Files.createDirectories(tempDir.resolve("b")).resolve("data.csv");
        Files.writeString(first, "id\n1\n");
        Files.writeString(second, "id\n2\n");
        ProfileRunner runner = new ProfileRunner(AnalyzeConfig.defaults());
        Path out = tempDir.resolve("out");
        ProfileOutput.Artifacts a = ProfileOutput.write(runner.run(first), out);
        String original = Files.readString(a.json());
        ProfileOutput.Artifacts b = ProfileOutput.write(runner.run(second), out);
        assertNotEquals(a.json(), b.json());
        assertNotEquals(a.text(), b.text());
        assertEquals(original, Files.readString(a.json()));
        assertTrue(Files.readString(b.json()).contains(second.toString()));
    }

    @Test
    void profilesACsvAndWritesDeterministicTextAndJson() throws IOException {
        Path file = tempDir.resolve("people.csv");
        StringBuilder content = new StringBuilder("id,name,amount\n");
        for (int i = 0; i < 200; i++) {
            content.append(i).append(',')
                    .append(i % 3 == 0 ? "red" : i % 3 == 1 ? "green" : "blue").append(',')
                    .append(i % 17 == 0 ? "" : Double.toString(i * 0.5)).append('\n');
        }
        Files.writeString(file, content, StandardCharsets.UTF_8);

        AnalyzeConfig config = new AnalyzeConfig(
                new SampleSpec(500, 1),
                List.of(),
                null,
                new ProfilerConfig(3, 32, 1_000, 10_000));
        TableProfile profile = new ProfileRunner(config).run(file);

        assertEquals("CSV", profile.metadata().format());
        assertEquals(3, profile.columns().size());
        assertEquals(Order.INCREASING, profile.column("id").sortedness().order());
        assertEquals(3, profile.column("name").distinctCount());
        assertEquals(200, profile.column("id").rows());
        assertTrue(profile.column("amount").nullCount() > 0);

        String text = ProfileOutput.renderText(profile);
        assertTrue(text.contains("Column statistics"));
        assertTrue(text.contains("candidate sort keys:"));
        assertTrue(profile.crossColumn().candidateSortKeys().contains("id"));

        Map<String, Object> map = ProfileOutput.toMap(profile);
        assertNotNull(map.get("file"));
        assertNotNull(map.get("sample"));
        assertNotNull(map.get("columns"));
        assertNotNull(map.get("crossColumn"));

        ProfileOutput.Artifacts first = ProfileOutput.write(profile, tempDir.resolve("one"));
        ProfileOutput.Artifacts second = ProfileOutput.write(profile, tempDir.resolve("two"));
        assertEquals(Files.readString(first.json(), StandardCharsets.UTF_8),
                Files.readString(second.json(), StandardCharsets.UTF_8));
        assertTrue(Files.size(first.text()) > 0);
        assertTrue(Files.readString(first.json(), StandardCharsets.UTF_8).startsWith("{"));
    }

    @Test
    void jsonSerializerHandlesEscapesAndNonFiniteNumbers() {
        String json = Json.pretty(Map.of(
                "text", "line\n\"quoted\"",
                "nan", Double.NaN,
                "value", 1.5));
        assertTrue(json.contains("line\\n\\\"quoted\\\""));
        assertTrue(json.contains("\"NaN\""));
        assertTrue(json.contains("1.5"));
    }
}
