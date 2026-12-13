package io.github.telemetry.server.cluster;

import io.github.telemetry.common.ControlMessage;
import io.github.telemetry.server.service.AuditBatchWriter;
import io.github.telemetry.server.service.MetricAggregatorService;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

//@RestController
//@RequiredArgsConstructor
public class AdminAndRegistryController {

//    private final ClientRegistryAndWatchdogService registryService;
//    private final ClusterCoordinatorService clusterCoordinator;
//    private final MetricAggregatorService metricAggregator;
//    private final AuditBatchWriter auditBatchWriter;
//
//    @GetMapping("/registry/services")
//    public ResponseEntity<?> getServices() {
//        return ResponseEntity.ok(Map.of(
//                "services", registryService.getRegisteredServices().values(),
//                "latestMetrics", metricAggregator.getLatestSummaries(),
//                "auditCheckpoints", auditBatchWriter.getCommittedCheckpoints()
//        ));
//    }
//
//    @GetMapping("/registry/cluster")
//    public ResponseEntity<?> getClusterStatus() {
//        return ResponseEntity.ok(Map.of(
//                "serverId", clusterCoordinator.getServerId(),
//                "liveServers", clusterCoordinator.getLastKnownLiveServers(),
//                "fairShare", clusterCoordinator.getLastComputedFairShare(),
//                "ownedPartitions", clusterCoordinator.getOwnedPartitions(),
//                "lagBytes", clusterCoordinator.getTotalLagBytes(),
//                "backpressureActive", registryService.isBackpressureActive()
//        ));
//    }
//
//    @PostMapping("/admin/control/log-level")
//    public ResponseEntity<?> setLogLevel(@RequestBody LogLevelRequest req) {
//        registryService.broadcastControlCommand(ControlMessage.builder()
//                .type(ControlMessage.Type.SET_LOG_LEVEL)
//                .appName(req.getAppName() != null ? req.getAppName() : "*")
//                .logLevel(req.getLevel())
//                .build());
//        return ResponseEntity.accepted().body(Map.of("status", "DISPATCHED", "command", "SET_LOG_LEVEL"));
//    }
//
//    @PostMapping("/admin/control/throttle")
//    public ResponseEntity<?> setThrottle(@RequestBody ThrottleRequest req) {
//        registryService.broadcastControlCommand(ControlMessage.builder()
//                .type(ControlMessage.Type.SET_THROTTLE)
//                .appName(req.getAppName() != null ? req.getAppName() : "*")
//                .minAllowedLevel(req.getMinAllowedLevel())
//                .dropRatio(req.getDropRatio())
//                .build());
//        return ResponseEntity.accepted().body(Map.of("status", "DISPATCHED", "command", "SET_THROTTLE"));
//    }
//
//    @PostMapping("/admin/control/partitions")
//    public ResponseEntity<?> setPartitions(@RequestBody PartitionRequest req) {
//        registryService.broadcastControlCommand(ControlMessage.builder()
//                .type(ControlMessage.Type.SET_PARTITIONS)
//                .appName(req.getAppName())
//                .activePartitions(req.getPartitions())
//                .build());
//        return ResponseEntity.accepted().body(Map.of("status", "DISPATCHED", "command", "SET_PARTITIONS"));
//    }
//
//    @Data
//    public static class LogLevelRequest {
//        private String appName;
//        private String level;
//    }
//
//    @Data
//    public static class ThrottleRequest {
//        private String appName;
//        private String minAllowedLevel;
//        private double dropRatio;
//    }
//
//    @Data
//    public static class PartitionRequest {
//        private String appName;
//        private int partitions;
//    }
}
