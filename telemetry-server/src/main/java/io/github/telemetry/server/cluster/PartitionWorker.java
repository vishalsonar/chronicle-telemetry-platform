package io.github.telemetry.server.cluster;

import io.github.telemetry.common.ChronicleConstants;
import io.github.telemetry.common.TelemetryRecord;
import io.github.telemetry.server.service.AuditBatchWriter;
import io.github.telemetry.server.service.ClusterPartitionSnapshotService;
import io.github.telemetry.server.service.LogRoutingService;
import io.github.telemetry.server.service.MetricAggregatorService;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.queue.impl.StoreFileListener;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;

import java.io.File;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
public class PartitionWorker implements Runnable {

    @Getter
    private final String partitionName;
    private final Path partitionDir;
    private final FileChannel lockChannel;
    private final FileLock fileLock;

    private final LogRoutingService logRoutingService;
    private final MetricAggregatorService metricAggregatorService;
    private final AuditBatchWriter auditBatchWriter;
    private final ClusterPartitionSnapshotService snapshotService;
    private final Runnable onWorkerTerminated;

    private final AtomicBoolean running = new AtomicBoolean(true);
    private final CountDownLatch stoppedLatch = new CountDownLatch(1);
    @Getter
    private final AtomicLong unconsumedBytesEstimate = new AtomicLong(0);

    private ChronicleQueue queue;
    private ExcerptTailer tailer;

    public PartitionWorker(
            String partitionName,
            Path partitionDir,
            FileChannel lockChannel,
            FileLock fileLock,
            LogRoutingService logRoutingService,
            MetricAggregatorService metricAggregatorService,
            AuditBatchWriter auditBatchWriter,
            ClusterPartitionSnapshotService snapshotService,
            Runnable onWorkerTerminated) {
        this.partitionName = partitionName;
        this.partitionDir = partitionDir;
        this.lockChannel = lockChannel;
        this.fileLock = fileLock;
        this.logRoutingService = logRoutingService;
        this.metricAggregatorService = metricAggregatorService;
        this.auditBatchWriter = auditBatchWriter;
        this.snapshotService = snapshotService;
        this.onWorkerTerminated = onWorkerTerminated;
    }

    @Override
    public void run() {
        try {
            if (!Files.exists(partitionDir)) {
                return;
            }

            StoreFileListener cleanupListener = new StoreFileListener() {
                @Override
                public void onAcquired(int cycle, File file) {}

                @Override
                public void onReleased(int cycle, File file) {
                    if (file != null && file.exists() && file.getName().endsWith(".cq4")) {
                        if (file.delete()) {
                            log.info("Deleted released Chronicle store file: {}", file.getAbsolutePath());
                        }
                    }
                }
            };

            this.queue = SingleChronicleQueueBuilder.binary(partitionDir.toFile())
                    .rollCycle(RollCycles.FAST_HOURLY)
                    .storeFileListener(cleanupListener)
                    .build();

            this.tailer = queue.createTailer(ChronicleConstants.CENTRAL_TAILER_NAME);
            TelemetryRecord reusableRecord = new TelemetryRecord();

            log.info("Claimed and started tailing partition: {}", partitionName);

            while (running.get()) {
                if (!Files.exists(partitionDir)) {
                    log.warn("Owned partition directory {} deleted externally; self-healing.", partitionName);
                    break;
                }

                boolean read = tailer.readBytes(reusableRecord);
                if (read) {
                    dispatch(reusableRecord);
                } else {
                    if (isDraining()) {
                        log.info("Partition {} is .draining and reached EOF; retiring directory.", partitionName);
                        closeQueueSafely();
                        snapshotService.releaseLockSafely(fileLock, lockChannel);
                        snapshotService.deleteDirectoryRecursively(partitionDir);
                        return;
                    }
                    updateLagEstimate();
                    Thread.sleep(5);
                }
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.error("Error in PartitionWorker for {}", partitionName, e);
        } finally {
            closeQueueSafely();
            snapshotService.releaseLockSafely(fileLock, lockChannel);
            stoppedLatch.countDown();
            onWorkerTerminated.run();
        }
    }

    private void dispatch(TelemetryRecord record) {
        switch (record.getEventType()) {
            case LOG -> logRoutingService.routeLog(record);
            case METRIC -> metricAggregatorService.recordMetric(record);
            case AUDIT -> {
                long index = tailer.index();
                auditBatchWriter.enqueue(record, partitionName, index);
            }
        }
    }

    private void updateLagEstimate() {
        try {
            if (queue != null && tailer != null) {
                long endIdx = queue.createAppender().lastIndexAppended();
                long curIdx = tailer.index();
                long delta = Math.max(0, endIdx - curIdx);
                unconsumedBytesEstimate.set(delta * 256L);
            }
        } catch (Exception ignored) {
        }
    }

    public boolean isDraining() {
        return snapshotService.isDraining(partitionDir);
    }

    public void stopAndAwaitRelease(long timeoutMs) {
        running.set(false);
        try {
            stoppedLatch.await(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void closeQueueSafely() {
        if (queue != null) {
            try {
                queue.close();
            } catch (Exception e) {
                log.warn("Error closing ChronicleQueue for {}", partitionName, e);
            } finally {
                queue = null;
            }
        }
    }
}
