package io.github.telemetry.server.record;

import io.github.telemetry.common.util.Constant;
import io.github.telemetry.common.util.LoggingPropertiesFileUtil;
import lombok.Getter;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

@Component
@Scope(ConfigurableBeanFactory.SCOPE_PROTOTYPE)
public class StreamLockLease implements AutoCloseable {

    @Getter
    private Path directory;
    private FileLock lock;
    private FileChannel channel;

    @Getter
    private Properties loggingProperties;

    public StreamLockLease tryAcquireLock(Path directory) throws IOException {
        if (directory == null) {
            throw new IllegalArgumentException("directory must not be null");
        }
        this.directory = directory;
        if (!Files.isDirectory(directory)) {
            Files.createDirectories(directory);
        }
        Path lockPath = directory.resolve(Constant.LOCK_FILE_NAME);
        FileChannel localChannel = null;
        FileLock localLock = null;
        try {
            localChannel = FileChannel.open(lockPath, Constant.OPEN_OPTIONS);
            localLock = localChannel.tryLock();
            if (localLock == null) {
                closeQuietly(null, localChannel);
                throw new IllegalStateException("Another process already holds lock: " + lockPath);
            }
            Path loggingFilePath = directory.resolve(Constant.LOGGING_CONFIG_FILE_NAME);
            Properties props = LoggingPropertiesFileUtil.readFromFilePath(loggingFilePath);
            close();
            this.channel = localChannel;
            this.lock = localLock;
            this.loggingProperties = props;
            return this;
        } catch (OverlappingFileLockException overlappingFileLockException) {
            closeQuietly(localLock, localChannel);
            throw new IllegalStateException("Overlapping lock on: " + lockPath, overlappingFileLockException);
        } catch (RuntimeException | IOException exception) {
            closeQuietly(localLock, localChannel);
            throw exception;
        }
    }

    @Override
    public void close() {
        FileLock currentLock = this.lock;
        FileChannel currentChannel = this.channel;
        this.lock = null;
        this.channel = null;
        closeQuietly(currentLock, currentChannel);
    }

    private static void closeQuietly(FileLock lockToClose, FileChannel channelToClose) {
        if (lockToClose != null) {
            try {
                if (lockToClose.isValid()) {
                    lockToClose.release();
                }
            } catch (IOException ignored) {
            }
        }
        if (channelToClose != null) {
            try {
                if (channelToClose.isOpen()) {
                    channelToClose.close();
                }
            } catch (IOException ignored) {
            }
        }
    }
}
