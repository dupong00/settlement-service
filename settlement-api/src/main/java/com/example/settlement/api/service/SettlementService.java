package com.example.settlement.api.service;

import java.time.LocalDate;
import java.time.ZoneId;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.example.settlement.api.domain.ProcessedEvent;
import com.example.settlement.api.domain.ProcessedEventId;
import com.example.settlement.api.domain.Settlement;
import com.example.settlement.api.domain.SettlementAdjustment;
import com.example.settlement.api.domain.SettlementId;
import com.example.settlement.api.repository.ProcessedEventRepository;
import com.example.settlement.api.repository.SettlementAdjustmentRepository;
import com.example.settlement.api.repository.SettlementRepository;
import com.example.settlement.common.PaymentEvent;
import com.example.settlement.common.SettlementClosed;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
@RequiredArgsConstructor
public class SettlementService {

    public static final ZoneId KST = ZoneId.of("Asia/Seoul");
    private static final String ADJUSTMENT_GROUP = "settlement-adjustment";

    private final SettlementRepository settlementRepository;
    private final SettlementAdjustmentRepository settlementAdjustmentRepository;
    private final ProcessedEventRepository processedEventRepository;

    @Transactional
    public void close(SettlementClosed closed) {
        // 정산 일자는 윈도우 시작 시각의 KST 날짜. 윈도우 경계가 KST 자정이 아니면 여기서 날짜가 어긋난다
        LocalDate date = closed.windowStart().atZone(KST).toLocalDate();
        settlementRepository.findById(new SettlementId(closed.merchantId(), date))
                .ifPresentOrElse(
                        settlement -> settlement.reclose(closed.amount()),
                        () -> settlementRepository.save(
                                Settlement.close(closed.merchantId(), date, closed.windowStart(), closed.amount())));
    }

    @Transactional
    public void applyLateEvent(PaymentEvent event) {
        // 재전달된 이벤트는 이미 처리 기록이 있으므로 보정을 다시 쌓지 않는다. 동시에 들어와도 PK가 막는다
        if (processedEventRepository.existsById(new ProcessedEventId(ADJUSTMENT_GROUP, event.eventId()))) {
            log.info("이미 반영한 보정 이벤트 eventId={}", event.eventId());
            return;
        }
        processedEventRepository.save(ProcessedEvent.of(ADJUSTMENT_GROUP, event.eventId()));
        settlementAdjustmentRepository.save(SettlementAdjustment.of(event.eventId(), event.merchantId(),
                event.occurredAt().atZone(KST).toLocalDate(), LocalDate.now(KST), event.signedAmount()));
    }
}
