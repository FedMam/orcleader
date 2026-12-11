package org.graphtreeheap.orcleader.bench;

import java.io.IOException;
import java.nio.file.*;
import java.security.*;
import java.util.*;

/** Provenance shared by measurement and sampling reports. */
public final class RunMetadata {
    private RunMetadata() { }
    public static Map<String, Object> source(Path path) throws IOException {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (var in = Files.newInputStream(path)) {
                byte[] buffer = new byte[65536];
                int count;
                while ((count = in.read(buffer)) != -1) digest.update(buffer, 0, count);
            }
            return Map.of("path", path.toAbsolutePath().normalize().toString(), "bytes", Files.size(path),
                    "sha256", HexFormat.of().formatHex(digest.digest()));
        } catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
    public static Map<String, Object> environment() {
        return Map.of("java", System.getProperty("java.version"), "os", System.getProperty("os.name"),
                "osVersion", System.getProperty("os.version"), "arch", System.getProperty("os.arch"),
                "processors", Runtime.getRuntime().availableProcessors(),
                "maxHeapBytes", Runtime.getRuntime().maxMemory(), "parquet", org.apache.parquet.Version.FULL_VERSION,
                "orc", org.apache.orc.OrcFile.class.getPackage().getImplementationVersion() == null
                        ? "unknown" : org.apache.orc.OrcFile.class.getPackage().getImplementationVersion(),
                "hadoop", org.apache.hadoop.util.VersionInfo.getVersion(),
                "codecLibraries", Map.of("snappy", library("org.xerial.snappy.Snappy"),
                        "zstd", library("com.github.luben.zstd.Zstd"), "lz4", library("net.jpountz.lz4.LZ4Factory"),
                        "gzip", "JDK " + System.getProperty("java.version")));
    }
    private static String library(String name) {
        try {
            Class<?> type = Class.forName(name, false, RunMetadata.class.getClassLoader());
            String version = type.getPackage().getImplementationVersion();
            if (version != null) return version;
            return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).getFileName().toString();
        } catch (ClassNotFoundException e) { return "unavailable"; }
        catch (java.net.URISyntaxException e) { return "unknown"; }
    }
}
