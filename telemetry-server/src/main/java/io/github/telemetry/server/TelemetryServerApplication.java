package io.github.telemetry.server;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class TelemetryServerApplication {

    public static void main(String[] args) {
        SpringApplication.run(TelemetryServerApplication.class, args);
    }
}
