package io.github.telemetry.server.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.telemetry.common.ChronicleConstants;
import io.github.telemetry.common.ControlMessage;
import io.github.telemetry.server.cluster.PartitionWorker;
import io.github.telemetry.server.data.BackpressureState;
import io.github.telemetry.server.data.ClientInstanceInfo;
import io.github.telemetry.server.data.ClusterRuntimeState;
import io.github.telemetry.server.interfaces.ClientInstanceInfoMapper;
import io.github.telemetry.server.interfaces.ControlCommandBroadcaster;
import io.github.telemetry.server.interfaces.PartitionWorkerFactory;
import io.github.telemetry.server.service.AuditBatchWriter;
import io.github.telemetry.server.service.ClusterPartitionSnapshotService;
import io.github.telemetry.server.service.LogRoutingService;
import io.github.telemetry.server.service.MetricAggregatorService;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Scope;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@Configuration
public class TelemetryServerConfiguration {

    @Bean
    @Scope(value = ConfigurableBeanFactory.SCOPE_SINGLETON)
    public ObjectMapper objectMapper() {
        return new ObjectMapper();
    }

    @Bean
    @Scope(value = ConfigurableBeanFactory.SCOPE_PROTOTYPE)
    public ClientInstanceInfo clientInstanceInfo(
            @Value("${chronicle.client.default-app-name:unknown-app}") String appName,
            @Value("${chronicle.client.default-instance-id:local-1}") String instanceId,
            @Value("${chronicle.client.default-partitions:1}") int activePartitions,
            @Value("${chronicle.client.default-log-level:INFO}") String logLevel
    ) {
        return new ClientInstanceInfo(appName, instanceId, activePartitions, logLevel, System.currentTimeMillis());
    }

    @Bean(name = "clientRegistryMap")
    @Scope(value = ConfigurableBeanFactory.SCOPE_SINGLETON)
    public ConcurrentHashMap<String, ClientInstanceInfo> clientRegistryMap() {
        return new ConcurrentHashMap<>();
    }

    @Bean(destroyMethod = "close")
    @Scope(value = ConfigurableBeanFactory.SCOPE_SINGLETON)
    public ChronicleQueue controlQueue(@Value("${chronicle.base-dir:$(pwd)/chronicle}") String baseDir) throws IOException {
        Path path = ChronicleConstants.controlQueuePath(baseDir);
        Files.createDirectories(path);
        return SingleChronicleQueueBuilder.binary(path.toFile()).rollCycle(RollCycles.FAST_HOURLY).build();
    }

    @Bean
    @Scope(value = ConfigurableBeanFactory.SCOPE_SINGLETON)
    public ExcerptTailer controlTailer(ChronicleQueue controlQueue) {
        return controlQueue.createTailer("server-control-registry");
    }

    @Bean
    @Scope(value = ConfigurableBeanFactory.SCOPE_SINGLETON)
    public ExcerptAppender controlAppender(ChronicleQueue controlQueue) {
        return controlQueue.createAppender();
    }

    @Bean
    @Scope(value = ConfigurableBeanFactory.SCOPE_SINGLETON)
    public ControlCommandBroadcaster controlCommandBroadcaster(ExcerptAppender controlAppender) {
        Object broadcastLock = new Object();
        return command -> {
            if (controlAppender == null || command == null) {
                return;
            }
            synchronized (broadcastLock) {
                command.setTimestampEpochMs(System.currentTimeMillis());
                controlAppender.writeBytes(command);
            }
        };
    }

    @Bean
    @Scope(value = ConfigurableBeanFactory.SCOPE_SINGLETON)
    public BackpressureState backpressureState() {
        return new BackpressureState(new AtomicBoolean(false));
    }

    @Bean
    @Scope(value = ConfigurableBeanFactory.SCOPE_PROTOTYPE)
    public ControlMessage controlMessage() {
        return new ControlMessage();
    }

    @Bean
    @Scope(value = ConfigurableBeanFactory.SCOPE_SINGLETON)
    public ClientInstanceInfoMapper clientInstanceInfoMapper() {
        return msg -> new ClientInstanceInfo(
                msg.getAppName(),
                msg.getInstanceId(),
                msg.getActivePartitions(),
                msg.getLogLevel(),
                msg.getTimestampEpochMs()
        );
    }

    @Bean(destroyMethod = "close")
    @Scope(value = ConfigurableBeanFactory.SCOPE_SINGLETON)
    public ClusterRuntimeState clusterRuntimeState() {
        String serverId = ClusterRuntimeState.resolveDefaultServerId();
        return new ClusterRuntimeState(
                serverId,
                new AtomicBoolean(false),
                new AtomicInteger(1),
                new AtomicInteger(1),
                new ConcurrentHashMap<>(),
                Executors.newCachedThreadPool(r -> {
                    Thread thread = new Thread(r, "partition-tailer-" + serverId);
                    thread.setDaemon(false);
                    return thread;
                })
        );
    }

    @Bean
    @Scope(value = ConfigurableBeanFactory.SCOPE_SINGLETON)
    public PartitionWorkerFactory partitionWorkerFactory(
            LogRoutingService logRoutingService,
            MetricAggregatorService metricAggregatorService,
            AuditBatchWriter auditBatchWriter,
            ClusterPartitionSnapshotService snapshotService,
            ClusterRuntimeState runtimeState
    ) {
        return (folderName, dir, channel, lock) -> new PartitionWorker(
                folderName,
                dir,
                channel,
                lock,
                logRoutingService,
                metricAggregatorService,
                auditBatchWriter,
                snapshotService,
                () -> runtimeState.ownedWorkers().remove(folderName)
        );
    }

}