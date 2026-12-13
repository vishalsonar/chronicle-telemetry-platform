package io.github.telemetry.server.handler;

import io.github.telemetry.common.record.TelemetryRecord;
import io.github.telemetry.server.record.StreamLockLease;
import lombok.extern.slf4j.Slf4j;
import net.openhft.chronicle.core.io.InvalidMarshallableException;
import net.openhft.chronicle.core.threads.EventHandler;
import net.openhft.chronicle.core.threads.InvalidEventHandlerException;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.wire.DocumentContext;
import net.openhft.chronicle.wire.Wire;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
@Component
@Scope(ConfigurableBeanFactory.SCOPE_PROTOTYPE)
public class StreamEventHandler implements EventHandler {

    private long droppedRecords;
    private ExcerptTailer tailer;
    private StreamLockLease streamLockLease;
    private BlockingQueue<TelemetryRecord> sharedBuffer;

    private final TelemetryRecord reusableRecord;
    private final AtomicReference<ChronicleQueue> chronicleQueue;

    public StreamEventHandler() {
        this.reusableRecord = new TelemetryRecord();
        this.chronicleQueue = new AtomicReference<>();
    }

    public StreamEventHandler init(StreamLockLease streamLockLease, ChronicleQueue chronicleQueue, BlockingQueue<TelemetryRecord> sharedBuffer) {
        this.streamLockLease = streamLockLease;
        this.sharedBuffer = sharedBuffer;
        this.chronicleQueue.set(chronicleQueue);
        this.tailer = chronicleQueue != null ? chronicleQueue.createTailer() : null;
        this.droppedRecords = 0L;
        log.info("Initialized StreamEventHandler for directory={}", streamLockLease != null ? streamLockLease.getDirectory() : null);
        log.debug("StreamEventHandler init details: queue={}, bufferSize={}", chronicleQueue != null ? chronicleQueue.file() : null, sharedBuffer != null ? sharedBuffer.size() : -1);
        return this;
    }

    @Override
    public boolean action() throws InvalidEventHandlerException, InvalidMarshallableException {
        ExcerptTailer localTailer = this.tailer;
        if (localTailer == null) {
            ChronicleQueue queue = chronicleQueue.get();
            if (queue == null) {
                return false;
            }
            localTailer = queue.createTailer();
            this.tailer = localTailer;
        }

        try (DocumentContext documentContext = localTailer.readingDocument()) {
            if (!documentContext.isPresent()) {
                return false;
            }
            Wire wire = documentContext.wire();
            if (wire == null) {
                return false;
            }
            reusableRecord.readMarshallable(wire);
            if (!sharedBuffer.offer(reusableRecord.deepCopy())) {
                droppedRecords++;
            }
            return true;
        }
    }

    @Override
    public void loopFinished() {
        log.info("Finishing StreamEventHandler for directory={}", streamLockLease != null ? streamLockLease.getDirectory() : null);
        if (tailer != null) {
            tailer.close();
            tailer = null;
        }
        ChronicleQueue queue = chronicleQueue.getAndSet(null);
        if (queue != null) {
            queue.close();
        }
        if (streamLockLease != null) {
            streamLockLease.close();
        }
        if (droppedRecords > 0) {
            log.warn("StreamEventHandler finished with droppedRecords={}", droppedRecords);
        } else {
            log.debug("StreamEventHandler finished cleanly with droppedRecords=0");
        }
        droppedRecords = 0L;
        EventHandler.super.loopFinished();
    }
}
