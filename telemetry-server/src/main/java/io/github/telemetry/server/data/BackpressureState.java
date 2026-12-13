package io.github.telemetry.server.data;

import java.util.concurrent.atomic.AtomicBoolean;

public record BackpressureState(
        AtomicBoolean active
) {
    public boolean isActive() {
        return active.get();
    }

    public void setActive(boolean value) {
        active.set(value);
    }

    public boolean engageIfInactive() {
        return active.compareAndSet(false, true);
    }

    public boolean clearIfActive() {
        return active.compareAndSet(true, false);
    }
}
