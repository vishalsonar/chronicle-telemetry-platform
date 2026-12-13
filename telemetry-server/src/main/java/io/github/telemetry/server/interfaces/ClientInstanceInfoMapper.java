package io.github.telemetry.server.interfaces;

import io.github.telemetry.common.ControlMessage;
import io.github.telemetry.server.data.ClientInstanceInfo;

@FunctionalInterface
public interface ClientInstanceInfoMapper {
    ClientInstanceInfo map(ControlMessage message);
}
