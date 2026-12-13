package io.github.telemetry.client;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@Slf4j
@Component
@EnableScheduling
@RequiredArgsConstructor
public class SampleWorkloadGenerator {

    private final ChronicleClientPublisher publisher;

    @Scheduled(fixedRate = 250)
    public void emitTraffic() {
        String traceId = UUID.randomUUID().toString().substring(0, 12);
        MDC.put("traceId", traceId);
        try {
            double latencyMs = ThreadLocalRandom.current().nextDouble(0.5, 45.0);
            log.info("Processed order flow step in {} ms", String.format("%.2f", latencyMs));
            if (latencyMs > 38.0) {
                log.warn("Elevated execution latency detected: {} ms", String.format("%.2f", latencyMs));
            }

            publisher.publishMetric("order.latency.ms", latencyMs, Map.of("region", "sg-1"));

            if (ThreadLocalRandom.current().nextInt(5) == 0) {
                String eventId = UUID.randomUUID().toString();
                publisher.publishAudit(eventId, "{\"action\":\"ORDER_SUBMITTED\",\"traceId\":\"" + traceId + "\"}");
            }
        } finally {
            MDC.clear();
        }
    }
}
