package io.github.telemetry.client.listener;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import io.github.telemetry.client.appender.TelemetryClientLogbackAppender;
import io.github.telemetry.client.processor.TelemetryClientEnvironmentPostProcessor;
import io.github.telemetry.common.enumeration.TelemetryRollCycle;
import io.github.telemetry.common.util.Constant;
import io.github.telemetry.common.util.LoggingPropertiesFileUtil;
import io.github.telemetry.common.util.StreamMetadataFileUtil;
import lombok.NonNull;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import org.slf4j.ILoggerFactory;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationEnvironmentPreparedEvent;
import org.springframework.boot.logging.DeferredLog;
import org.springframework.context.ApplicationListener;
import org.springframework.core.env.Environment;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

public class TelemetryClientApplicationListener implements ApplicationListener<ApplicationEnvironmentPreparedEvent> {

    private static final DeferredLog LOG = new DeferredLog();

    public static void replayTo() {
        LOG.replayTo(TelemetryClientApplicationListener.class);
    }

    @Override
    public void onApplicationEvent(@NonNull ApplicationEnvironmentPreparedEvent event) {
        if (Boolean.FALSE.equals(event.getEnvironment().getProperty(Constant.PROP_CLIENT_ENABLED, Boolean.class, true))) {
            return;
        }
        try {
            doOnApplicationEvent(event);
            LoggingPropertiesFileUtil.writeToFile(event.getEnvironment());
            StreamMetadataFileUtil.write(event.getEnvironment(), Constant.PROP_SPRING_APPLICATION_NAME, Constant.PROP_CLIENT_QUEUE_ROLL_CYCLE);
        } catch (Exception exception) {
            LOG.error("Failed to initialize telemetry client", exception);
            throw new IllegalStateException("Failed to initialize telemetry client", exception);
        } finally {
            TelemetryClientEnvironmentPostProcessor.replayTo();
            TelemetryClientApplicationListener.replayTo();
        }
    }

    private void doOnApplicationEvent(@NonNull ApplicationEnvironmentPreparedEvent event) throws IOException {
        ILoggerFactory factory = LoggerFactory.getILoggerFactory();
        if (!(factory instanceof LoggerContext context)) {
            LOG.warn("Skipping telemetry appender registration; SLF4J factory is not Logback LoggerContext: " + factory.getClass().getName());
            return;
        }
        ChronicleQueue queue = createQueue(event.getEnvironment());
        TelemetryClientLogbackAppender.setQueue(queue);
        TelemetryClientLogbackAppender.setPattern(event.getEnvironment().getProperty(Constant.PROP_FILE_PATTERN_LAYOUT, Constant.DEFAULT_LOG_PATTERN));
        Logger rootLogger = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        if (rootLogger.getAppender(Constant.APPENDER_NAME) == null) {
            TelemetryClientLogbackAppender appender = new TelemetryClientLogbackAppender();
            appender.setContext(context);
            appender.setName(Constant.APPENDER_NAME);
            appender.start();
            rootLogger.addAppender(appender);
            LOG.info("Attached Logback appender " + Constant.APPENDER_NAME + " to ROOT logger");
        } else {
            LOG.debug("Logback appender " + Constant.APPENDER_NAME + " already attached; skipping");
        }
    }

    private ChronicleQueue createQueue(Environment environment) throws IOException {
        String baseDir = environment.getProperty(Constant.PROP_BASE_DIR, Constant.DEFAULT_BASE_DIR);
        String streamDir = environment.getProperty(Constant.PROP_STREAM_DIR, Constant.DEFAULT_STREAM_DIR);
        String rollCycle = environment.getProperty(Constant.PROP_ROLL_CYCLE, Constant.DEFAULT_ROLL_CYCLE);
        Path path = Path.of(baseDir, streamDir);
        Files.createDirectories(path);
        RollCycles resolvedRollCycle = TelemetryRollCycle.resolveOrDefault(rollCycle);
        LOG.info("Initializing ChronicleQueue at " + path + " with rollCycle=" + resolvedRollCycle);
        return SingleChronicleQueueBuilder.binary(path.toFile()).rollCycle(resolvedRollCycle).build();
    }
}
