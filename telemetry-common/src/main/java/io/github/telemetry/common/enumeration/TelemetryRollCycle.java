package io.github.telemetry.common.enumeration;

import net.openhft.chronicle.queue.RollCycles;

import java.util.Locale;
import java.util.Optional;

public enum TelemetryRollCycle {

    FIVE_MINUTELY("5M", RollCycles.FIVE_MINUTELY),
    TEN_MINUTELY("10M", RollCycles.TEN_MINUTELY),
    TWENTY_MINUTELY("20M", RollCycles.TWENTY_MINUTELY),
    HALF_HOURLY("30M", RollCycles.HALF_HOURLY),
    FAST_HOURLY("1H", RollCycles.FAST_HOURLY),
    TWO_HOURLY("2H", RollCycles.TWO_HOURLY),
    FOUR_HOURLY("4H", RollCycles.FOUR_HOURLY),
    SIX_HOURLY("6H", RollCycles.SIX_HOURLY),
    FAST_DAILY("1D", RollCycles.FAST_DAILY),
    WEEKLY("1W", RollCycles.WEEKLY);

    private final String code;
    private final RollCycles rollCycle;

    TelemetryRollCycle(String code, RollCycles rollCycle) {
        this.code = code;
        this.rollCycle = rollCycle;
    }

    public String code() {
        return code;
    }

    public RollCycles rollCycle() {
        return rollCycle;
    }

    public static Optional<TelemetryRollCycle> fromConfig(String value) {
        if (value == null || value.isBlank()) {
            return Optional.empty();
        }
        String normalized = value.trim().toUpperCase(Locale.ROOT);
        for (TelemetryRollCycle option : values()) {
            if (option.code.equals(normalized) || option.name().equals(normalized)) {
                return Optional.of(option);
            }
        }
        return Optional.empty();
    }

    public static RollCycles resolveOrDefault(String value) {
        return fromConfig(value).map(TelemetryRollCycle::rollCycle).orElse(RollCycles.DEFAULT);
    }
}

