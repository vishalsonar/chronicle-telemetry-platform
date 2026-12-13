package io.github.telemetry.server.data;

import io.github.telemetry.server.cluster.PartitionWorker;
import lombok.Getter;
import lombok.Setter;

import java.io.Closeable;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class ClusterRuntimeState implements Closeable {

    private final String serverId;
    private final AtomicBoolean shuttingDown;
    private final AtomicInteger lastKnownLiveServers;
    private final AtomicInteger lastComputedFairShare;
    private final ConcurrentMap<String, PartitionWorker> ownedWorkers;
    private final ExecutorService workerExecutor;

    @Getter
    @Setter
    private volatile boolean backpressureActive;

    public ClusterRuntimeState(
            String serverId,
            AtomicBoolean shuttingDown,
            AtomicInteger lastKnownLiveServers,
            AtomicInteger lastComputedFairShare,
            ConcurrentMap<String, PartitionWorker> ownedWorkers,
            ExecutorService workerExecutor) {
        this.serverId = Objects.requireNonNull(serverId, "serverId must not be null");
        this.shuttingDown = Objects.requireNonNull(shuttingDown, "shuttingDown must not be null");
        this.lastKnownLiveServers = Objects.requireNonNull(lastKnownLiveServers, "lastKnownLiveServers must not be null");
        this.lastComputedFairShare = Objects.requireNonNull(lastComputedFairShare, "lastComputedFairShare must not be null");
        this.ownedWorkers = Objects.requireNonNull(ownedWorkers, "ownedWorkers must not be null");
        this.workerExecutor = Objects.requireNonNull(workerExecutor, "workerExecutor must not be null");
    }

    public static String resolveDefaultServerId() {
        try {
            String host = InetAddress.getLocalHost().getHostName();
            return host + "-" + UUID.randomUUID().toString().substring(0, 8);
        } catch (UnknownHostException unknownHostException) {
            return "server-" + UUID.randomUUID().toString().substring(0, 8);
        }
    }

    public String serverId() {
        return serverId;
    }

    public ConcurrentMap<String, PartitionWorker> ownedWorkers() {
        return ownedWorkers;
    }

    public ExecutorService workerExecutor() {
        return workerExecutor;
    }

    public boolean isShuttingDown() {
        return shuttingDown.get();
    }

    public void setShuttingDown(boolean value) {
        shuttingDown.set(value);
    }

    public int getLastKnownLiveServers() {
        return lastKnownLiveServers.get();
    }

    public void setLastKnownLiveServers(int count) {
        lastKnownLiveServers.set(Math.max(1, count));
    }

    public int getLastComputedFairShare() {
        return lastComputedFairShare.get();
    }

    public void setLastComputedFairShare(int fairShare) {
        lastComputedFairShare.set(Math.max(1, fairShare));
    }

    @Override
    public void close() {
        shuttingDown.set(true);
        workerExecutor.shutdown();
        try {
            if (!workerExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                workerExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            workerExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
