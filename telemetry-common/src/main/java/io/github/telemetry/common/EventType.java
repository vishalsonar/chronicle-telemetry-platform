package io.github.telemetry.common;

public enum EventType {
    LOG((byte) 1),
    METRIC((byte) 2),
    AUDIT((byte) 3);

    private final byte code;

    EventType(byte code) {
        this.code = code;
    }

    public byte code() {
        return code;
    }

    public static EventType fromCode(byte code) {
        return switch (code) {
            case 1 -> LOG;
            case 2 -> METRIC;
            case 3 -> AUDIT;
            default -> throw new IllegalArgumentException("Unknown EventType code: " + code);
        };
    }
}
