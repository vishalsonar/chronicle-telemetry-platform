package io.github.telemetry.client.processor;

import io.github.telemetry.common.util.Constant;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.env.EnvironmentPostProcessor;
import org.springframework.boot.logging.DeferredLog;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.support.ResourcePropertySource;

import java.io.IOException;

public class TelemetryClientEnvironmentPostProcessor implements EnvironmentPostProcessor {

    private static final DeferredLog LOG = new DeferredLog();

    public static void replayTo() {
        LOG.replayTo(TelemetryClientEnvironmentPostProcessor.class);
    }

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        String resourceName = Constant.CLIENT_PROPERTIES_FILE_NAME;
        ClassPathResource resource = new ClassPathResource(resourceName);
        if (!resource.exists()) {
            LOG.warn("Telemetry defaults resource not found on classpath: " + resourceName);
            return;
        }
        try {
            environment.getPropertySources().addLast(new ResourcePropertySource(resource));
            LOG.info("Loaded telemetry defaults from classpath resource: " + resourceName);
        } catch (IOException ioException) {
            LOG.warn("Failed to load telemetry defaults from classpath resource: " + resourceName, ioException);
        }
    }
}
