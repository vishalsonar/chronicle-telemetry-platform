package io.github.telemetry.server.configuration;

import io.github.telemetry.common.record.TelemetryRecord;
import net.openhft.chronicle.core.threads.EventLoop;
import net.openhft.chronicle.core.threads.HandlerPriority;
import net.openhft.chronicle.threads.EventGroup;
import net.openhft.chronicle.threads.EventGroupBuilder;
import net.openhft.chronicle.threads.Pauser;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Scope;

import java.io.File;
import java.nio.file.Path;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

@Configuration
public class TelemetryServerConfiguration {

    @Value("${telemetry.server.queue.dir.base:telemetry}")
    private String baseDir;

    @Value("${telemetry.server.queue.dir.stream:stream}")
    private String streamDir;

    @Value("${telemetry.server.event-loop.name:telemetry-event-loop}")
    private String name;

    @Value("${telemetry.server.event-loop.pauser-sleep-ms:1000}")
    private int pauserSleepMs;

    @Value("${telemetry.server.event-loop.concurrent-threads-num:1}")
    private int concurrentThreadsNum;

    @Bean(name = "telemetryEventLoop", destroyMethod = "close")
    @Scope(ConfigurableBeanFactory.SCOPE_SINGLETON)
    public EventLoop telemetryEventLoop() {
        EventGroupBuilder builder = EventGroupBuilder.builder()
                                                     .withName(name)
                                                     .withDaemon(true)
                                                     .withPauser(Pauser.millis(pauserSleepMs))
                                                     .withConcurrentThreadsNum(concurrentThreadsNum)
                                                     .withConcurrentPauserSupplier(() -> Pauser.millis(pauserSleepMs))
                                                     .withBlockingPauserSupplier(Pauser::balanced)
                                                     .withPriorities(HandlerPriority.MEDIUM)
                                                     .bindingNoneByDefault();
        EventGroup eventLoop = builder.build();
        eventLoop.start();
        return eventLoop;
    }

    @Bean(name = "basePath")
    @Scope(ConfigurableBeanFactory.SCOPE_SINGLETON)
    public Path basePath() {
        return Path.of(baseDir + File.separator + streamDir);
    }

    @Bean(name = "telemetryRecordSharedBuffer")
    @Scope(ConfigurableBeanFactory.SCOPE_PROTOTYPE)
    public BlockingQueue<TelemetryRecord> telemetrySharedBuffer(@Value("${telemetry.server.event-loop.buffer.capacity:16384}") int capacity) {
        return new ArrayBlockingQueue<>(capacity);
    }
}
