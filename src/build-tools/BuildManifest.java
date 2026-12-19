import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.jar.JarFile;

/** Build-time provenance and exact runtime inventory; runs with the Maven JDK. */
public class BuildManifest {
    private static String hash(Path path) throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        try (var input = Files.newInputStream(path)) {
            byte[] buffer = new byte[1 << 20]; int count;
            while ((count = input.read(buffer)) != -1) digest.update(buffer, 0, count);
        }
        return HexFormat.of().formatHex(digest.digest());
    }
    private static String sourceHash(Path root) throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        try (var paths = Files.walk(root.resolve("src"))) {
            for (var path : paths.filter(Files::isRegularFile).sorted().toList()) {
                digest.update(root.relativize(path).toString().replace(File.separatorChar, '/').getBytes(StandardCharsets.UTF_8));
                digest.update(Files.readAllBytes(path));
            }
        }
        digest.update(Files.readAllBytes(root.resolve("pom.xml")));
        return HexFormat.of().formatHex(digest.digest());
    }
    private static void write(Path path, Map<String, String> properties) throws Exception {
        Files.createDirectories(path.getParent());
        var text = new StringBuilder();
        for (var entry : new TreeMap<>(properties).entrySet()) text.append(entry.getKey()).append('=').append(entry.getValue()).append('\n');
        Files.writeString(path, text, StandardCharsets.UTF_8);
    }
    public static void main(String[] args) throws Exception {
        String mode = args[0]; Path root = Path.of(args[1]).toAbsolutePath().normalize();
        Path output = Path.of(args[2]);
        if (mode.equals("source")) {
            write(output, Map.of("format", "1", "source.sha256", sourceHash(root)));
            return;
        }
        if (!mode.equals("runtime")) throw new IllegalArgumentException("unknown build manifest mode");
        Path jar = Path.of(args[3]); var properties = new TreeMap<String, String>();
        properties.put("format", "1"); properties.put("jar.name", jar.getFileName().toString()); properties.put("jar.sha256", hash(jar));
        var expected = new HashSet<String>();
        try (var archive = new JarFile(jar.toFile())) {
            var stamp = new Properties();
            try (var input = archive.getInputStream(archive.getJarEntry("META-INF/orcleader-build.properties"))) { stamp.load(input); }
            String source = sourceHash(root);
            if (!source.equals(stamp.getProperty("source.sha256"))) throw new IllegalStateException("sources changed during build");
            properties.put("source.sha256", source);
            String classpath = archive.getManifest().getMainAttributes().getValue("Class-Path");
            if (classpath != null) for (String entry : classpath.split("\\s+")) {
                if (!entry.matches("lib/[A-Za-z0-9._+-]+\\.jar")) throw new IllegalStateException("unexpected runtime path: " + entry);
                String name = entry.substring(4);
                if (!expected.add(name)) throw new IllegalStateException("duplicate runtime library: " + name);
                properties.put("library." + name, hash(jar.getParent().resolve(entry)));
            }
        }
        Path libraryDirectory = jar.getParent().resolve("lib");
        if (Files.isDirectory(libraryDirectory)) try (var files = Files.list(libraryDirectory)) {
            for (var file : files.filter(p -> p.getFileName().toString().endsWith(".jar")).toList()) {
                if (!expected.contains(file.getFileName().toString())) Files.delete(file);
            }
        }
        write(output, properties);
    }
}
