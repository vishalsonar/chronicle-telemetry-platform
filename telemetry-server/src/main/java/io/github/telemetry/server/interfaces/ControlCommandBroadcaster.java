package io.github.telemetry.server.interfaces;

import io.github.telemetry.common.ControlMessage;

@FunctionalInterface
public interface ControlCommandBroadcaster {
    void broadcast(ControlMessage command);
}
