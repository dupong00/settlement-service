package com.example.settlement.api.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.example.settlement.api.service.SettlementService;
import com.example.settlement.common.PaymentEvent;
import com.example.settlement.common.SettlementClosed;
import com.example.settlement.common.Topics;

import lombok.RequiredArgsConstructor;
import tools.jackson.databind.json.JsonMapper;

@Component
@RequiredArgsConstructor
public class SettlementEventConsumer {

    private final SettlementService settlementService;
    private final JsonMapper jsonMapper;

    @KafkaListener(topics = Topics.SETTLEMENT_CLOSED, groupId = "settlement-ledger")
    public void onClosed(String value) {
        settlementService.close(jsonMapper.readValue(value, SettlementClosed.class));
    }

    @KafkaListener(topics = Topics.LATE_EVENTS, groupId = "settlement-adjustment")
    public void onLate(String value) {
        settlementService.applyLateEvent(jsonMapper.readValue(value, PaymentEvent.class));
    }
}
