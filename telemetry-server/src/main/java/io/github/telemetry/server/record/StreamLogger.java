package io.github.telemetry.server.record;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.encoder.PatternLayoutEncoder;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.util.LogbackMDCAdapter;
import ch.qos.logback.core.rolling.RollingFileAppender;
import ch.qos.logback.core.rolling.SizeAndTimeBasedRollingPolicy;
import ch.qos.logback.core.status.Status;
import ch.qos.logback.core.util.FileSize;
import io.github.telemetry.common.util.Constant;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.slf4j.spi.MDCAdapter;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

@Slf4j
@Component
@Scope(ConfigurableBeanFactory.SCOPE_PROTOTYPE)
public class StreamLogger implements AutoCloseable {

    private LoggerContext context;
    private RollingFileAppender<ILoggingEvent> fileAppender;

    @Getter
    private org.slf4j.Logger logger;

    @Override
    public void close() {
        RollingFileAppender<ILoggingEvent> appender = this.fileAppender;
        this.fileAppender = null;
        if (appender != null) {
            appender.stop();
        }
        LoggerContext ctx = this.context;
        this.context = null;
        if (ctx != null) {
            if (log.isDebugEnabled()) {
                log.debug("Stopping stream logger context={}", ctx.getName());
            }
            ctx.stop();
        }
    }

    public StreamLogger build(String loggerName, Properties props) {
        if (log.isDebugEnabled()) {
            log.debug("Building stream logger name={}", loggerName);
        }
        close();
        LoggerContext loggerContext = new LoggerContext();
        loggerContext.setName(loggerName);
        MDCAdapter mdcAdapter = MDC.getMDCAdapter();
        if (mdcAdapter instanceof LogbackMDCAdapter logbackMdcAdapter) {
            loggerContext.setMDCAdapter(logbackMdcAdapter);
        } else {
            loggerContext.setMDCAdapter(new LogbackMDCAdapter());
        }
        String fileName = props.getProperty(Constant.PROP_FILE_NAME);
        String filePattern = props.getProperty(Constant.PROP_FILE_PATTERN);
        Logger rootLogger = loggerContext.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        rootLogger.setLevel(Level.toLevel(props.getProperty(Constant.PROP_LEVEL_ROOT), Level.INFO));
        loggerContext.start();
        RollingFileAppender<ILoggingEvent> appender = null;
        if (fileName != null && !fileName.isBlank()) {
            Path logPath = Path.of(fileName).toAbsolutePath();
            ensureParentDirectory(logPath, loggerName);
            appender = new RollingFileAppender<>();
            appender.setContext(loggerContext);
            appender.setName(Constant.APPENDER_FILE);
            appender.setFile(logPath.toString());
            appender.setImmediateFlush(true);
            appender.setEncoder(buildEncoder(loggerContext, Constant.RAW_MESSAGE_PATTERN));
            if (filePattern != null && !filePattern.isBlank()) {
                SizeAndTimeBasedRollingPolicy<ILoggingEvent> policy = new SizeAndTimeBasedRollingPolicy<>();
                policy.setContext(loggerContext);
                policy.setParent(appender);
                policy.setFileNamePattern(filePattern);
                policy.setMaxFileSize(FileSize.valueOf(props.getProperty(Constant.PROP_MAX_FILE_SIZE, Constant.DEFAULT_MAX_FILE_SIZE)));
                policy.setMaxHistory(parseIntOrDefault(props.getProperty(Constant.PROP_MAX_HISTORY)));
                policy.setTotalSizeCap(FileSize.valueOf(props.getProperty(Constant.PROP_TOTAL_SIZE_CAP, Constant.DEFAULT_TOTAL_SIZE_CAP)));
                appender.setRollingPolicy(policy);
                policy.start();
            }
            appender.start();
            rootLogger.addAppender(appender);
            this.fileAppender = appender;
            log.info("Configured rolling file appender for logger={} file={}", loggerName, logPath);
        } else {
            log.warn("No {} configured for logger={}", Constant.PROP_FILE_NAME, loggerName);
        }
        configureLoggerLevels(loggerContext, props);
        this.context = loggerContext;
        this.logger = loggerContext.getLogger(loggerName);
        if (appender == null || appender.isStarted()) {
            this.logger.info("Test");
        } else {
            log.error("File appender failed to start for logger={}; skipping test log", loggerName);
            logStatuses(loggerContext, loggerName);
        }
        log.info("Started stream logger name={}", loggerName);
        return this;
    }

    private PatternLayoutEncoder buildEncoder(LoggerContext loggerContext, String pattern) {
        PatternLayoutEncoder encoder = new PatternLayoutEncoder();
        encoder.setContext(loggerContext);
        encoder.setPattern(pattern);
        encoder.start();
        return encoder;
    }

    private void configureLoggerLevels(LoggerContext loggerContext, Properties props) {
        for (Map.Entry<Object, Object> entry : props.entrySet()) {
            Object rawKey = entry.getKey();
            if (!(rawKey instanceof String key)) {
                continue;
            }
            if (key.startsWith(Constant.PROP_LEVEL_PREFIX) && !key.equals(Constant.PROP_LEVEL_ROOT)) {
                String pkg = key.substring(Constant.PROP_LEVEL_PREFIX.length());
                Object rawVal = entry.getValue();
                String levelStr = rawVal instanceof String s ? s : String.valueOf(rawVal);
                loggerContext.getLogger(pkg).setLevel(Level.toLevel(levelStr, Level.INFO));
            }
        }
    }

    private void ensureParentDirectory(Path logPath, String loggerName) {
        Path parent = logPath.getParent();
        if (parent == null || Files.isDirectory(parent)) {
            return;
        }
        try {
            Files.createDirectories(parent);
        } catch (IOException ioException) {
            log.error("Failed to create log directory={} for logger={}", parent, loggerName, ioException);
        }
    }

    private static int parseIntOrDefault(String value) {
        if (value == null || value.isBlank()) {
            return Integer.parseInt(Constant.DEFAULT_MAX_HISTORY);
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException _) {
            return Integer.parseInt(Constant.DEFAULT_MAX_HISTORY);
        }
    }

    private void logStatuses(LoggerContext loggerContext, String loggerName) {
        var statusManager = loggerContext.getStatusManager();
        if (statusManager == null) {
            return;
        }
        for (Status status : statusManager.getCopyOfStatusList()) {
            if (status.getLevel() >= Status.WARN) {
                log.warn("Logback status [{}] logger={}: {}", status.getLevel(), loggerName, status.getMessage(), status.getThrowable());
            }
        }
    }
}
