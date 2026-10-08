package com.example.payment.kafka;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.example.payment.config.PaymentProperties;
import com.example.payment.repository.OutboxRepository;
import com.example.settlement.common.Topics;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.json.JsonMapper;

/**
 * outbox에 쌓인 결제 이벤트를 payment-events로 보내는 폴링 릴레이. 키는 paymentId.
 *
 * <p>스레드 하나가 발행 순서대로 읽고 보내며, 브로커 응답을 받은 행만 지운다. 보낸 뒤 지우기 전에 죽으면 재시작 후 같은 이벤트를
 * 다시 보내므로 발행은 최소 한 번이다. 중복은 settlement-streams가 eventId로 거른다.
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "payment.publish-mode", havingValue = "outbox", matchIfMissing = true)
public class OutboxRelay {

    private static final long SEND_TIMEOUT_SEC = 30;

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;
    private final PaymentProperties properties;

    /** 보낼 행이 batch만큼 차 있으면 기다리지 않고 이어서 읽는다 */
    @Scheduled(fixedDelayString = "${payment.outbox.poll-interval}")
    public void relay() {
        int batchSize = properties.outbox().batchSize();
        List<OutboxRepository.Row> rows;
        do {
            rows = outboxRepository.findReady(batchSize);
            if (rows.isEmpty()) {
                return;
            }
            List<Long> sent = send(rows);
            pauseBeforeDelete();
            if (!sent.isEmpty()) {
                outboxRepository.deleteAll(sent);
            }
            if (sent.size() < rows.size()) {
                return;     // 실패한 행부터는 다음 조회 때 다시 보낸다
            }
        } while (rows.size() == batchSize);
    }

    // 한꺼번에 보내고 응답을 순서대로 확인한다. 처음 실패한 행 앞까지만 지워서 뒤 행이 앞 행보다 먼저 확정되지 않게 한다
    private List<Long> send(List<OutboxRepository.Row> rows) {
        List<CompletableFuture<SendResult<String, String>>> futures = new ArrayList<>(rows.size());
        for (OutboxRepository.Row row : rows) {
            futures.add(kafkaTemplate.send(Topics.PAYMENT_EVENTS, row.event().paymentId(),
                    jsonMapper.writeValueAsString(row.event())));
        }
        List<Long> sent = new ArrayList<>(rows.size());
        for (int i = 0; i < rows.size(); i++) {
            try {
                futures.get(i).get(SEND_TIMEOUT_SEC, TimeUnit.SECONDS);
                sent.add(rows.get(i).id());
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                log.warn("outbox 발행 실패, 다음 조회 때 다시 보낸다 eventId={} sent={}/{}",
                        rows.get(i).event().eventId(), sent.size(), rows.size(), e);
                break;
            }
        }
        return sent;
    }

    private void pauseBeforeDelete() {
        long pauseMs = properties.outbox().pauseBeforeDelete().toMillis();
        if (pauseMs > 0) {
            log.info("실험용 장애 주입: 발행 후 삭제 전 {}ms 대기", pauseMs);
            try {
                Thread.sleep(pauseMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
