package io.github.telemetry.server.handler;

import io.github.telemetry.common.record.TelemetryRecord;
import io.github.telemetry.common.util.TextUtils;
import io.github.telemetry.server.record.StreamLogger;
import lombok.extern.slf4j.Slf4j;
import net.openhft.chronicle.core.io.InvalidMarshallableException;
import net.openhft.chronicle.core.threads.EventHandler;
import net.openhft.chronicle.core.threads.InvalidEventHandlerException;
import org.slf4j.Logger;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

import java.util.concurrent.BlockingQueue;

@Slf4j
@Component
@Scope(ConfigurableBeanFactory.SCOPE_PROTOTYPE)
public class StreamLogEventHandler implements EventHandler {

    private StreamLogger streamLogger;
    private Logger logger;
    private String loggerName;
    private BlockingQueue<TelemetryRecord> sharedBuffer;
    private boolean nullBufferWarned;

    public StreamLogEventHandler init(StreamLogger streamLogger, BlockingQueue<TelemetryRecord> sharedBuffer) {
        this.streamLogger = streamLogger;
        this.logger = streamLogger != null ? streamLogger.getLogger() : null;
        this.loggerName = this.logger != null ? this.logger.getName() : null;
        this.sharedBuffer = sharedBuffer;
        this.nullBufferWarned = false;
        log.info("Initialized StreamLogEventHandler for logger={}", loggerName);
        if (log.isDebugEnabled()) {
            log.debug("StreamLogEventHandler init details: streamLogger={}, bufferSize={}", streamLogger, sharedBuffer != null ? sharedBuffer.size() : -1);
        }
        return this;
    }

    @Override
    public boolean action() throws InvalidEventHandlerException, InvalidMarshallableException {
        BlockingQueue<TelemetryRecord> queue = this.sharedBuffer;
        if (queue == null) {
            if (!nullBufferWarned) {
                nullBufferWarned = true;
                log.warn("Shared buffer is null; releasing handler tick for logger={}", loggerName);
            }
            return false;
        }
        TelemetryRecord telemetryRecord = queue.poll();
        if (telemetryRecord == null) {
            return false;
        }
        writeToStreamLogger(telemetryRecord);
        return true;
    }

    @Override
    public void loopFinished() {
        log.info("Finishing StreamLogEventHandler for logger={}", loggerName);
        int drained = 0;
        BlockingQueue<TelemetryRecord> queue = this.sharedBuffer;
        if (queue != null) {
            TelemetryRecord telemetryRecord;
            while ((telemetryRecord = queue.poll()) != null) {
                writeToStreamLogger(telemetryRecord);
                drained++;
            }
        }
        if (log.isDebugEnabled()) {
            log.debug("Drained {} queued records during loopFinished for logger={}", drained, loggerName);
        }
        if (streamLogger != null) {
            streamLogger.close();
        }
        EventHandler.super.loopFinished();
    }

    public void writeToStreamLogger(TelemetryRecord telemetryRecord) {
        String message = telemetryRecord.getFormattedLine();
        if (this.logger == null || message == null || message.isBlank()) {
            return;
        }
        if (this.logger.isInfoEnabled()) {
            this.logger.info(TextUtils.stripTrailingNewlines(message));
        }
    }

}
