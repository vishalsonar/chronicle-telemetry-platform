package io.github.telemetry.server.interfaces;

import io.github.telemetry.server.cluster.PartitionWorker;

import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Path;

@FunctionalInterface
public interface PartitionWorkerFactory {
    PartitionWorker create(String folderName, Path dir, FileChannel channel, FileLock lock);
}
