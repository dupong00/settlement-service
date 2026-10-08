package com.example.payment.service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import com.example.payment.config.PaymentProperties;
import com.example.payment.config.PaymentProperties.PublishMode;
import com.example.payment.domain.PaymentLedger;
import com.example.payment.kafka.PaymentEventPublisher;
import com.example.payment.repository.OutboxRepository;
import com.example.payment.repository.PaymentLedgerRepository;
import com.example.settlement.common.PaymentEvent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * 부하 실험용 결제 생성기. 실제 결제 API는 결제 1건마다 원장 1행과 outbox 1행을 한 트랜잭션에 쓴다.
 * 여기서는 한 요청으로 수만 건을 만들므로, 실제처럼 작은 트랜잭션이 이어지도록 {@link #CHUNK}건씩 나눠 커밋한다.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentGenerateService {

    private static final int CHUNK = 1000;

    private final PaymentLedgerRepository paymentLedgerRepository;
    private final OutboxRepository outboxRepository;
    private final PaymentEventPublisher paymentEventPublisher;
    private final TransactionTemplate transactionTemplate;
    private final PaymentProperties properties;

    public GeneratePaymentsResult generate(GeneratePaymentsCommand command) {
        List<PaymentEvent> events = createEvents(command);
        PublishSchedule schedule = PublishSchedule.plan(events, command);
        if (properties.publishMode() == PublishMode.OUTBOX) {
            saveWithOutbox(events, schedule);
        } else {
            // 원장이 커밋된 뒤 메모리에서 발행한다. 발행 전에 죽으면 그 이벤트는 사라진다
            paymentLedgerRepository.saveAll(events.stream().map(PaymentLedger::from).toList());
            paymentEventPublisher.publish(events, schedule);
        }
        log.info("결제 이벤트 생성 mode={} events={} late={} base={}",
                properties.publishMode(), events.size(), schedule.late(), command.base());
        return new GeneratePaymentsResult(events.size(), schedule.late());
    }

    // 원장과 outbox를 같은 트랜잭션에 쓴다. 원장이 커밋되면 발행할 기록도 반드시 남고, 롤백되면 둘 다 없다
    private void saveWithOutbox(List<PaymentEvent> events, PublishSchedule schedule) {
        Instant now = Instant.now();
        for (int from = 0; from < events.size(); from += CHUNK) {
            List<PaymentEvent> chunk = events.subList(from, Math.min(from + CHUNK, events.size()));
            List<Instant> availableAt = schedule.delays().subList(from, from + chunk.size()).stream()
                    .map(now::plus).toList();
            transactionTemplate.executeWithoutResult(status -> {
                paymentLedgerRepository.saveAll(chunk.stream().map(PaymentLedger::from).toList());
                outboxRepository.insert(chunk.stream().map(PaymentEvent::eventId).toList(), availableAt);
            });
        }
    }

    // 발생 시각 순으로 정렬해서 돌려준다. 순서가 섞이면 지연을 주입하지 않아도 stream time이 앞서 나간다
    private List<PaymentEvent> createEvents(GeneratePaymentsCommand command) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        List<PaymentEvent> events = new ArrayList<>();
        for (int i = 0; i < command.count(); i++) {
            String paymentId = UUID.randomUUID().toString();
            String merchantId = "m-" + random.nextInt(command.merchants());
            long amount = random.nextLong(10, 1000) * 100;
            Instant approvedAt = command.base().toInstant().plusMillis(random.nextLong(command.spreadSec() * 1000L));
            events.add(new PaymentEvent(UUID.randomUUID(), paymentId, merchantId, PaymentEvent.Type.APPROVED, amount, approvedAt));
            if (random.nextDouble() < command.cancelRatio()) {
                events.add(new PaymentEvent(UUID.randomUUID(), paymentId, merchantId, PaymentEvent.Type.CANCELED, amount,
                        approvedAt.plusSeconds(random.nextLong(1, 30))));
            }
        }
        events.sort(Comparator.comparing(PaymentEvent::occurredAt));
        return events;
    }
}
