package io.github.telemetry.server.service;

import io.github.telemetry.common.TelemetryRecord;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

@Slf4j
@Service
public class MetricAggregatorService {

    private final ConcurrentHashMap<String, List<Double>> windowBuckets = new ConcurrentHashMap<>();
    private volatile Map<String, MetricSummary> latestSummaries = Map.of();

    @Data
    @AllArgsConstructor
    public static class MetricSummary {
        private String appName;
        private String metricName;
        private long windowEndEpochMs;
        private long count;
        private double sum;
        private double min;
        private double max;
        private double p50;
        private double p95;
        private double p99;
    }

    public void recordMetric(TelemetryRecord record) {
        String key = record.getAppName() + "|" + record.getMetricName();
        windowBuckets.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>())
                .add(record.getMetricValue());
    }

    @Scheduled(fixedRate = 10_000)
    public void flush10SecondWindow() {
        if (windowBuckets.isEmpty()) {
            return;
        }
        long now = System.currentTimeMillis();
        Map<String, MetricSummary> snapshot = new ConcurrentHashMap<>();

        for (String key : new ArrayList<>(windowBuckets.keySet())) {
            List<Double> values = windowBuckets.remove(key);
            if (values == null || values.isEmpty()) continue;

            Collections.sort(values);
            int n = values.size();
            double sum = 0.0;
            for (double v : values) sum += v;

            String[] parts = key.split("\\|", 2);
            MetricSummary summary = new MetricSummary(
                    parts[0],
                    parts.length > 1 ? parts[1] : "metric",
                    now,
                    n,
                    sum,
                    values.get(0),
                    values.get(n - 1),
                    percentile(values, 0.50),
                    percentile(values, 0.95),
                    percentile(values, 0.99)
            );
            snapshot.put(key, summary);
            log.info("METRIC_SUMMARY [app={}, name={}, count={}, sum={}, min={}, max={}, p50={}, p95={}, p99={}]",
                    summary.getAppName(), summary.getMetricName(), summary.getCount(),
                    String.format("%.2f", summary.getSum()),
                    String.format("%.2f", summary.getMin()),
                    String.format("%.2f", summary.getMax()),
                    String.format("%.2f", summary.getP50()),
                    String.format("%.2f", summary.getP95()),
                    String.format("%.2f", summary.getP99()));
        }
        this.latestSummaries = snapshot;
    }

    private double percentile(List<Double> sorted, double q) {
        int idx = (int) Math.ceil(q * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(idx, sorted.size() - 1)));
    }

    public Map<String, MetricSummary> getLatestSummaries() {
        return latestSummaries;
    }
}
