package com.example.settlement.streams;

import java.util.Map;
import java.util.TreeMap;

import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.streams.KafkaStreams;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 실험 기록용으로 Streams 지표를 주기적으로 로그에 남긴다. 웹 서버가 없어 JMX 대신 로그로 본다.
 *
 * <p>suppress 버퍼 지표({@code suppression-buffer-size-*})는 DEBUG 기록 수준이라
 * {@code metrics.recording.level=DEBUG}일 때만 값이 쌓인다. {@code process-total}은 thread가 처리한 레코드 수로,
 * payment-events와 repartition 토픽을 모두 세므로 이벤트 하나가 2번 잡힌다. 값이 바뀔 때만 남긴다.
 */
@Component
@EnableScheduling
public class StreamsMetricsLogger {

    private static final Logger log = LoggerFactory.getLogger(StreamsMetricsLogger.class);

    private final StreamsBuilderFactoryBean factoryBean;
    private String last = "";

    public StreamsMetricsLogger(StreamsBuilderFactoryBean factoryBean) {
        this.factoryBean = factoryBean;
    }

    @Scheduled(fixedDelayString = "${settlement.metrics-log-interval:5000}")
    void logMetrics() {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        if (streams == null) {
            return;
        }
        Map<String, Object> picked = new TreeMap<>();
        double dropped = 0;
        double processed = 0;
        for (Map.Entry<MetricName, ? extends Metric> entry : streams.metrics().entrySet()) {
            MetricName name = entry.getKey();
            Object value = entry.getValue().metricValue();
            if (name.name().startsWith("suppression-buffer-") && name.name().endsWith("-max")
                    && value instanceof Double max && !max.isNaN()) {
                picked.put(name.name() + "[" + name.tags().get("task-id") + "]", max.longValue());
            } else if (name.name().equals("dropped-records-total") && name.group().equals("stream-task-metrics")
                    && value instanceof Double total) {
                dropped += total;
            } else if (name.name().equals("process-total") && name.group().equals("stream-thread-metrics")
                    && value instanceof Double total) {
                processed += total;
            }
        }
        String line = "state=" + streams.state() + " process-total=" + (long) processed
                + " dropped-records-total=" + (long) dropped + " " + picked;
        if (!line.equals(last)) {
            log.info("streams 지표 {}", line);
            last = line;
        }
    }
}
