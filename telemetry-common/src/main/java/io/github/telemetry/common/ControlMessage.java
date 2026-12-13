package io.github.telemetry.common;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.BytesMarshallable;
import net.openhft.chronicle.bytes.BytesOut;
import net.openhft.chronicle.core.io.IORuntimeException;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ControlMessage implements BytesMarshallable {

    public enum Type {
        HEARTBEAT((byte) 1),
        SET_LOG_LEVEL((byte) 2),
        SET_THROTTLE((byte) 3),
        SET_PARTITIONS((byte) 4);

        private final byte code;
        Type(byte code) { this.code = code; }
        public byte code() { return code; }
        public static Type fromCode(byte c) {
            return switch (c) {
                case 1 -> HEARTBEAT;
                case 2 -> SET_LOG_LEVEL;
                case 3 -> SET_THROTTLE;
                case 4 -> SET_PARTITIONS;
                default -> throw new IllegalArgumentException("Unknown ControlMessage.Type: " + c);
            };
        }
    }

    private Type type;
    private long timestampEpochMs;
    private String appName;
    private String instanceId;
    private int activePartitions;
    private String logLevel;          // For SET_LOG_LEVEL / HEARTBEAT
    private String minAllowedLevel;   // For SET_THROTTLE (e.g., WARN drops DEBUG/INFO)
    private double dropRatio;         // 0.0 to 1.0 probabilistic drop for noisy logs

    @Override
    public void writeMarshallable(BytesOut<?> bytes) {
        bytes.writeByte(type.code());
        bytes.writeLong(timestampEpochMs);
        bytes.writeUtf8(appName);
        bytes.writeUtf8(instanceId);
        bytes.writeInt(activePartitions);
        bytes.writeUtf8(logLevel);
        bytes.writeUtf8(minAllowedLevel);
        bytes.writeDouble(dropRatio);
    }

    @Override
    public void readMarshallable(BytesIn<?> bytes) throws IORuntimeException {
        this.type = Type.fromCode(bytes.readByte());
        this.timestampEpochMs = bytes.readLong();
        this.appName = bytes.readUtf8();
        this.instanceId = bytes.readUtf8();
        this.activePartitions = bytes.readInt();
        this.logLevel = bytes.readUtf8();
        this.minAllowedLevel = bytes.readUtf8();
        this.dropRatio = bytes.readDouble();
    }
}
