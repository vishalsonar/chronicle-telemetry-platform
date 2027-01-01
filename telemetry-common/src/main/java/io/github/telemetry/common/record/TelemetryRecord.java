package io.github.telemetry.common.record;

import lombok.*;
import net.openhft.chronicle.core.io.IORuntimeException;
import net.openhft.chronicle.wire.Marshallable;
import net.openhft.chronicle.wire.WireIn;
import net.openhft.chronicle.wire.WireOut;

@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TelemetryRecord implements Marshallable {

    private String formattedLine;

    public TelemetryRecord copy() {
        return TelemetryRecord.builder().formattedLine(this.formattedLine).build();
    }

    @Override
    public void writeMarshallable(WireOut wire) {
        wire.write("formattedLine").text(formattedLine);
    }

    @Override
    public void readMarshallable(WireIn wire) throws IORuntimeException {
        this.formattedLine = wire.read("formattedLine").text();
    }
}
