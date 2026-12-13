package io.github.telemetry.server.scheduler;

import io.github.telemetry.server.data.ClientInstanceInfo;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Component
public class DeadClientEvictionScheduler {

    private static final long HEARTBEAT_TIMEOUT_MS = 15_000L;

    @Autowired
    @Qualifier("clientRegistryMap")
    private ConcurrentHashMap<String, ClientInstanceInfo> registry;

    @Scheduled(fixedRate = 3000)
    public void evictDeadClients() {
        if (registry == null) {
            return;
        }
        long now = System.currentTimeMillis();
        registry.entrySet().removeIf(entry -> isExpiredAndLog(entry, now));
    }

    private boolean isExpiredAndLog(Map.Entry<String, ClientInstanceInfo> entry, long now) {
        boolean expired = (now - entry.getValue().lastHeartbeatEpochMs()) > HEARTBEAT_TIMEOUT_MS;
        if (expired) {
            log.warn("Evicting dead client instance {} (heartbeat exceeded 15s)", entry.getKey());
        }
        return expired;
    }
}
