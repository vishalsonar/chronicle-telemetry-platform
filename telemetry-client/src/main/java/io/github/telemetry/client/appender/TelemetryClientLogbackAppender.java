package io.github.telemetry.client.appender;

import ch.qos.logback.classic.PatternLayout;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.github.telemetry.common.util.Constant;
import io.github.telemetry.common.util.TextUtils;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.wire.DocumentContext;
import net.openhft.chronicle.wire.Wire;

import java.util.concurrent.atomic.AtomicReference;

public class TelemetryClientLogbackAppender extends AppenderBase<ILoggingEvent> {

    private static final AtomicReference<ChronicleQueue> CHRONICLE_QUEUE = new AtomicReference<>();
    private static volatile String PATTERN = Constant.DEFAULT_LOG_PATTERN;

    private final AtomicReference<PatternLayout> patternLayoutRef = new AtomicReference<>();
    private final ThreadLocal<ExcerptAppender> appenderLocal = new ThreadLocal<>();

    public static void setQueue(ChronicleQueue chronicleQueue) {
        CHRONICLE_QUEUE.set(chronicleQueue);
    }

    public static void setPattern(String pattern) {
        if (pattern != null && !pattern.isBlank()) {
            PATTERN = pattern;
        }
    }

    @Override
    public void start() {
        PatternLayout layout = new PatternLayout();
        layout.setContext(getContext());
        layout.setPattern(PATTERN);
        layout.start();
        PatternLayout previous = patternLayoutRef.getAndSet(layout);
        if (previous != null && previous != layout) {
            previous.stop();
        }
        super.start();
    }

    @Override
    public void stop() {
        super.stop();
        appenderLocal.remove();
        PatternLayout layout = patternLayoutRef.getAndSet(null);
        if (layout != null) {
            layout.stop();
        }
    }

    @Override
    protected void append(ILoggingEvent event) {
        if (event == null || !isStarted()) {
            return;
        }
        ChronicleQueue queue = CHRONICLE_QUEUE.get();
        if (queue == null || queue.isClosed()) {
            return;
        }
        PatternLayout layout = patternLayoutRef.get();
        if (layout == null || !layout.isStarted()) {
            return;
        }
        ExcerptAppender appender = appenderLocal.get();
        if (appender == null || appender.queue() != queue) {
            appender = queue.createAppender();
            appenderLocal.set(appender);
        }
        String formattedLine = TextUtils.stripTrailingNewlines(layout.doLayout(event));
        try (DocumentContext documentContext = appender.writingDocument()) {
            Wire wire = documentContext.wire();
            if (wire != null) {
                wire.write("formattedLine").text(formattedLine);
            }
        } catch (Exception exception) {
            addError("Failed to append telemetry log event", exception);
        }
    }
}
