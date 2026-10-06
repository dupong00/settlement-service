package com.example.payment.domain;

import java.time.Instant;
import java.util.UUID;

import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;
import org.springframework.data.domain.Persistable;

import com.example.settlement.common.PaymentEvent;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

/** 발행한 결제 이벤트의 원본 기록. 정산 대사의 기준이 된다. */
@Entity
@Table(name = "payment_ledger")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class PaymentLedger implements Persistable<UUID> {

    @JdbcTypeCode(SqlTypes.CHAR)
    @Id
    private UUID eventId;

    @Column(nullable = false)
    private String paymentId;

    @Column(nullable = false)
    private String merchantId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private PaymentEvent.Type type;

    @Column(nullable = false)
    private long amount;

    @Column(nullable = false)
    private Instant occurredAt;

    // id를 직접 넣는 엔티티라 save()가 merge 전에 SELECT를 하지 않도록 새 엔티티임을 알린다
    @Transient
    private boolean isNew = true;

    public static PaymentLedger from(PaymentEvent event) {
        PaymentLedger ledger = new PaymentLedger();
        ledger.eventId = event.eventId();
        ledger.paymentId = event.paymentId();
        ledger.merchantId = event.merchantId();
        ledger.type = event.type();
        ledger.amount = event.amount();
        ledger.occurredAt = event.occurredAt();
        return ledger;
    }

    @Override
    public UUID getId() {
        return eventId;
    }

    @Override
    public boolean isNew() {
        return isNew;
    }
}
