package com.example.payment.kafka;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.example.payment.service.PublishSchedule;
import com.example.settlement.common.PaymentEvent;
import com.example.settlement.common.Topics;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import tools.jackson.databind.json.JsonMapper;

/**
 * 직접 발행 방식({@code payment.publish-mode=direct}). 원장을 저장한 뒤 메모리 스케줄러로 payment-events에 보낸다. 키는 paymentId.
 *
 * <p>예약은 메모리에만 있어 발행 전에 프로세스가 죽으면 원장에는 있고 Kafka에는 없는 결제가 생긴다.
 * outbox와 비교하려고 남겨 둔다.
 */
@Component
@RequiredArgsConstructor
public class PaymentEventPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    /** 단일 스레드로 예약해 같은 시각에 예약된 이벤트는 넣은 순서대로 나간다 */
    public void publish(List<PaymentEvent> events, PublishSchedule schedule) {
        for (int i = 0; i < events.size(); i++) {
            PaymentEvent event = events.get(i);
            scheduler.schedule(() -> send(event), schedule.delays().get(i).toNanos() / 1000, TimeUnit.MICROSECONDS);
        }
    }

    private void send(PaymentEvent event) {
        kafkaTemplate.send(Topics.PAYMENT_EVENTS, event.paymentId(), jsonMapper.writeValueAsString(event));
    }

    @PreDestroy
    void shutdown() {
        scheduler.shutdownNow();
    }
}
