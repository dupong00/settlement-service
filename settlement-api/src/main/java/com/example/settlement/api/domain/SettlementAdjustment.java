package com.example.settlement.api.domain;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

/** 마감 이후 도착해 다음 정산에 반영하는 보정 */
@Entity
@Table(name = "settlement_adjustment")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class SettlementAdjustment {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @JdbcTypeCode(SqlTypes.CHAR)
    @Column(nullable = false)
    private UUID eventId;

    @Column(nullable = false)
    private String merchantId;

    // 이벤트가 원래 속했던 정산 일자
    @Column(nullable = false)
    private LocalDate originalDate;

    // 보정을 반영하는 정산 일자
    @Column(nullable = false)
    private LocalDate appliedDate;

    @Column(nullable = false)
    private long amount;

    @Column(nullable = false)
    private Instant createdAt;

    public static SettlementAdjustment of(UUID eventId, String merchantId, LocalDate originalDate,
                                          LocalDate appliedDate, long amount) {
        SettlementAdjustment adjustment = new SettlementAdjustment();
        adjustment.eventId = eventId;
        adjustment.merchantId = merchantId;
        adjustment.originalDate = originalDate;
        adjustment.appliedDate = appliedDate;
        adjustment.amount = amount;
        adjustment.createdAt = Instant.now();
        return adjustment;
    }
}
