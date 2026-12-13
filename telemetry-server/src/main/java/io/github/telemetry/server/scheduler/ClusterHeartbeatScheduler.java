package io.github.telemetry.server.scheduler;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.telemetry.common.ChronicleConstants;
import io.github.telemetry.server.data.ClusterRuntimeState;
import io.github.telemetry.server.data.ServerHeartbeat;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

@Slf4j
@Component
@RequiredArgsConstructor
public class ClusterHeartbeatScheduler {

    @Value("${chronicle.base-dir:/var/chronicle}")
    private String baseDir;

    private final ObjectMapper objectMapper;
    private final ClusterRuntimeState runtimeState;

    @PostConstruct
    public void init() throws IOException {
        Files.createDirectories(ChronicleConstants.clusterPath(baseDir));
        writeHeartbeat();
    }

    @Scheduled(fixedRate = 2500)
    public void writeHeartbeat() {
        if (runtimeState.isShuttingDown()) {
            return;
        }
        String serverId = runtimeState.serverId();
        try {
            Path clusterDir = ChronicleConstants.clusterPath(baseDir);
            Path hbFile = heartbeatFile(clusterDir, serverId);
            Path tmpFile = clusterDir.resolve("heartbeat-" + serverId + ".tmp");
            ServerHeartbeat hb = new ServerHeartbeat(serverId, System.currentTimeMillis(), runtimeState.ownedWorkers().size());
            Files.writeString(tmpFile, objectMapper.writeValueAsString(hb));
            Files.move(tmpFile, hbFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            log.warn("Failed writing cluster heartbeat for {}", serverId, e);
        }
    }

    @PreDestroy
    public void removeHeartbeatOnShutdown() {
        try {
            Files.deleteIfExists(heartbeatFile(ChronicleConstants.clusterPath(baseDir), runtimeState.serverId()));
        } catch (IOException ignored) {
        }
    }

    private Path heartbeatFile(Path clusterDir, String serverId) {
        return clusterDir.resolve("heartbeat-" + serverId + ".json");
    }
}
