package io.github.telemetry.common.util;

import org.springframework.core.env.ConfigurableEnvironment;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Properties;

public final class StreamMetadataFileUtil {

    private StreamMetadataFileUtil() {
    }

    public static void write(ConfigurableEnvironment environment, String... keys) throws IOException {
        if (environment == null || keys == null || keys.length == 0) {
            return;
        }
        Path file = resolveTargetPath(environment);
        Properties properties = read(file);
        for (String key : keys) {
            if (key == null || key.isBlank()) {
                continue;
            }
            String value = environment.getProperty(key);
            if (value != null) {
                properties.setProperty(key, value);
            }
        }
        Path parent = file.getParent();
        if (parent != null && !Files.isDirectory(parent)) {
            Files.createDirectories(parent);
        }
        try (OutputStream out = new BufferedOutputStream(Files.newOutputStream(file, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING))) {
            properties.store(out, null);
        }
    }

    public static Properties read(ConfigurableEnvironment environment) throws IOException {
        return read(resolveTargetPath(environment));
    }

    public static Properties read(Path filePath) throws IOException {
        Properties properties = new Properties();
        if (filePath == null || !Files.exists(filePath)) {
            return properties;
        }
        try (InputStream in = new BufferedInputStream(Files.newInputStream(filePath, StandardOpenOption.READ))) {
            properties.load(in);
        }
        return properties;
    }

    private static Path resolveTargetPath(ConfigurableEnvironment environment) {
        if (environment == null) {
            throw new IllegalArgumentException("environment must not be null");
        }
        String baseDir = environment.getProperty(Constant.PROP_BASE_DIR, Constant.DEFAULT_BASE_DIR);
        String streamDir = environment.getProperty(Constant.PROP_STREAM_DIR, Constant.DEFAULT_STREAM_DIR);
        return Path.of(baseDir, streamDir, Constant.META_FILE_NAME);
    }
}
