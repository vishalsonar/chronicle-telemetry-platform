package io.github.telemetry.server.scheduler;

import io.github.telemetry.common.ControlMessage;
import io.github.telemetry.server.data.ClientInstanceInfo;
import lombok.extern.slf4j.Slf4j;
import net.openhft.chronicle.queue.ExcerptTailer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Component
public class ClientRegistryScheduler {

    private static final long HEARTBEAT_TIMEOUT_MS = 15_000L;

    @Autowired
    @Qualifier("clientRegistryMap")
    private ConcurrentHashMap<String, ClientInstanceInfo> registry;

    @Autowired
    private ExcerptTailer controlTailer;

    @Scheduled(fixedDelay = 500)
    public void pollControlQueue() {
        if (controlTailer == null || registry == null) {
            return;
        }
        ControlMessage msg = new ControlMessage();
        while (controlTailer.readBytes(msg)) {
            handleControlMessage(msg);
        }
    }

    @Scheduled(fixedRate = 3000)
    public void evictDeadClients() {
        if (registry == null) {
            return;
        }
        long now = System.currentTimeMillis();
        registry.entrySet().removeIf(entry -> isExpiredAndLog(entry, now));
    }

    private void handleControlMessage(ControlMessage msg) {
        if (msg.getType() == ControlMessage.Type.HEARTBEAT) {
            registry.put(instanceKey(msg.getAppName(), msg.getInstanceId()), toClientInstanceInfo(msg));
        }
    }

    private boolean isExpiredAndLog(Map.Entry<String, ClientInstanceInfo> entry, long now) {
        boolean expired = (now - entry.getValue().lastHeartbeatEpochMs()) > HEARTBEAT_TIMEOUT_MS;
        if (expired) {
            log.warn("Evicting dead client instance {} (heartbeat exceeded 15s)", entry.getKey());
        }
        return expired;
    }

    private String instanceKey(String appName, String instanceId) {
        return appName + ":" + instanceId;
    }

    private ClientInstanceInfo toClientInstanceInfo(ControlMessage msg) {
        return new ClientInstanceInfo(
                msg.getAppName(),
                msg.getInstanceId(),
                msg.getActivePartitions(),
                msg.getLogLevel(),
                msg.getTimestampEpochMs()
        );
    }
}
