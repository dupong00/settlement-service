package com.example.settlement.api.domain;

import java.time.Instant;
import java.time.LocalDate;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

/** Streams가 마감한 가맹점별 일 정산 */
@Entity
@Table(name = "settlement")
@IdClass(SettlementId.class)
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class Settlement {

    @Id
    private String merchantId;

    @Id
    private LocalDate settlementDate;

    @Column(nullable = false)
    private Instant windowStart;

    @Column(nullable = false)
    private long amount;

    @Column(nullable = false)
    private Instant closedAt;

    public static Settlement close(String merchantId, LocalDate settlementDate, Instant windowStart, long amount) {
        Settlement settlement = new Settlement();
        settlement.merchantId = merchantId;
        settlement.settlementDate = settlementDate;
        settlement.windowStart = windowStart;
        settlement.amount = amount;
        settlement.closedAt = Instant.now();
        return settlement;
    }

    /** 같은 윈도우의 마감 결과가 다시 오면 마지막 값으로 덮어쓴다 */
    public void reclose(long amount) {
        this.amount = amount;
        this.closedAt = Instant.now();
    }
}
