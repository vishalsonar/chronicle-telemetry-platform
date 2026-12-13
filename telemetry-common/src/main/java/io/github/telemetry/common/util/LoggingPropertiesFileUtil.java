package io.github.telemetry.common.util;

import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.PropertySource;

import java.io.IOException;
import java.io.Reader;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Properties;

public final class LoggingPropertiesFileUtil {

    private LoggingPropertiesFileUtil() {
    }

    public static void writeToFile(ConfigurableEnvironment environment) throws IOException {
        Properties properties = extractLoggingProperties(environment);
        StringWriter out = new StringWriter();
        properties.store(out, null);
        Path target = resolveTargetPath(environment);
        Files.writeString(target, out.toString(), StandardCharsets.UTF_8);
    }

    public static Properties readFromFile(ConfigurableEnvironment environment) throws IOException {
        Path target = resolveTargetPath(environment);
        Properties properties = new Properties();
        try (Reader reader = Files.newBufferedReader(target, StandardCharsets.UTF_8)) {
            properties.load(reader);
        }
        return properties;
    }

    public static Properties readFromFilePath(Path filePath) throws IOException {
        Properties properties = new Properties();
        try (Reader reader = Files.newBufferedReader(filePath, StandardCharsets.UTF_8)) {
            properties.load(reader);
        }
        return properties;
    }

    public static boolean exists(ConfigurableEnvironment environment) {
        return Files.isRegularFile(resolveTargetPath(environment));
    }

    private static Path resolveTargetPath(ConfigurableEnvironment environment) {
        Objects.requireNonNull(environment, "environment must not be null");
        String baseDir = environment.getProperty(Constant.PROP_BASE_DIR, Constant.DEFAULT_BASE_DIR);
        String streamDir = environment.getProperty(Constant.PROP_STREAM_DIR, Constant.DEFAULT_STREAM_DIR);
        return Path.of(baseDir, streamDir, Constant.LOGGING_CONFIG_FILE_NAME);
    }

    private static Properties extractLoggingProperties(ConfigurableEnvironment environment) {
        Properties properties = new Properties();
        for (PropertySource<?> source : environment.getPropertySources()) {
            if (!(source instanceof EnumerablePropertySource<?> enumerable)) {
                continue;
            }
            for (String name : enumerable.getPropertyNames()) {
                if (!name.startsWith(Constant.LOGGING_PREFIX) || properties.containsKey(name)) {
                    continue;
                }
                String value = environment.getProperty(name);
                if (value != null) {
                    properties.setProperty(name, value);
                }
            }
        }
        return properties;
    }
}
