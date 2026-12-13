package io.github.telemetry.server.scheduler;

import io.github.telemetry.common.record.TelemetryRecord;
import io.github.telemetry.common.enumeration.TelemetryRollCycle;
import io.github.telemetry.common.util.Constant;
import io.github.telemetry.common.util.StreamMetadataFileUtil;
import io.github.telemetry.server.handler.StreamEventHandler;
import io.github.telemetry.server.handler.StreamLogEventHandler;
import io.github.telemetry.server.record.StreamLockLease;
import io.github.telemetry.server.record.StreamLogger;
import lombok.extern.slf4j.Slf4j;
import net.openhft.chronicle.core.threads.EventLoop;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.BlockingQueue;
import java.util.stream.Stream;

@Slf4j
@Component
public class StreamDiscoveryScheduler {

    @Autowired()
    @Qualifier("basePath")
    private Path basePath;

    @Value("${telemetry.server.scheduler.discovery.file.walk.maxDepth:3}")
    private int maxDepth;

    @Autowired
    @Qualifier("telemetryEventLoop")
    private EventLoop eventLoop;

    @Autowired
    @Qualifier("telemetryRecordSharedBuffer")
    private ObjectProvider<BlockingQueue<TelemetryRecord>> blockingQueue;

    @Autowired
    private ObjectProvider<StreamEventHandler> streamEventHandlers;

    @Autowired
    private ObjectProvider<StreamLogEventHandler> streamLogEventHandlers;

    @Autowired
    private ObjectProvider<StreamLockLease> streamLockLeases;

    @Autowired
    private ObjectProvider<StreamLogger> streamLoggers;

    @Scheduled(fixedDelayString = "${telemetry.server.scheduler.discovery.scan-delay-ms:1000}")
    public void discoverAndStartStreams() {
        if (!Files.isDirectory(basePath)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(basePath, maxDepth)) {
            walk.filter(Files::isRegularFile).filter(path -> path.getFileName() != null && Constant.LOGGING_CONFIG_FILE_NAME.equals(path.getFileName().toString()))
                                             .map(Path::getParent)
                                             .filter(dir -> dir != null && Files.isDirectory(dir))
                                             .filter(dir -> Files.notExists(dir.resolve(Constant.LOCK_FILE_NAME)))
                                             .distinct()
                                             .forEach(this::createStreamEventHandler);
        } catch (IOException ioException) {
            log.warn("Failed to scan base directory {}", basePath, ioException);
        }
    }

    public void createStreamEventHandler(Path directory) {
        StreamLockLease streamLockLease = null;
        StreamLogger streamLogger = null;
        ChronicleQueue chronicleQueue = null;
        boolean registered = false;
        try {
            Properties metaProperties = StreamMetadataFileUtil.read(directory.resolve(Constant.META_FILE_NAME));
            streamLockLease = streamLockLeases.getObject().tryAcquireLock(directory);
            streamLogger = streamLoggers.getObject().build(metaProperties.getProperty(Constant.PROP_SPRING_APPLICATION_NAME), streamLockLease.getLoggingProperties());
            BlockingQueue<TelemetryRecord> sharedBuffer = blockingQueue.getObject();
            RollCycles resolvedRollCycle = TelemetryRollCycle.resolveOrDefault(metaProperties.getProperty(Constant.PROP_CLIENT_QUEUE_ROLL_CYCLE));
            chronicleQueue = SingleChronicleQueueBuilder.binary(streamLockLease.getDirectory().toFile()).rollCycle(resolvedRollCycle).build();
            StreamEventHandler streamEventHandler = streamEventHandlers.getObject().init(streamLockLease, chronicleQueue, sharedBuffer);
            StreamLogEventHandler streamLogEventHandler = streamLogEventHandlers.getObject().init(streamLogger, sharedBuffer);
            eventLoop.addHandler(streamEventHandler);
            eventLoop.addHandler(streamLogEventHandler);
            registered = true;
            log.info("Registered stream event handler for directory={}", directory);
        } catch (IOException ioException) {
            log.error("Failed to acquire stream lock or register handler for directory={}", directory, ioException);
        } catch (RuntimeException ex) {
            log.error("Failed to initialize stream handlers for directory={}", directory, ex);
        } finally {
            if (!registered) {
                closeQuietly(chronicleQueue, "chronicleQueue", directory);
                closeQuietly(streamLogger, "streamLogger", directory);
                closeQuietly(streamLockLease, "streamLockLease", directory);
            }
        }
    }

    private void closeQuietly(AutoCloseable closeable, String name, Path directory) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception e) {
            log.warn("Failed to close {} during rollback for directory={}", name, directory, e);
        }
    }
}

