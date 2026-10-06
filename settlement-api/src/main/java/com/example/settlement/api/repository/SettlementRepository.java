package com.example.settlement.api.repository;

import java.time.LocalDate;
import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import com.example.settlement.api.domain.Settlement;
import com.example.settlement.api.domain.SettlementId;

public interface SettlementRepository extends JpaRepository<Settlement, SettlementId> {

    /**
     * 가맹점별 원본 결제 합(truth)과 확정 정산 + 보정 합(booked)을 조회한다.
     *
     * <p>원본은 payment-api의 {@code payment} 데이터베이스를 읽는다. 시각은 UTC로 저장하므로 KST 날짜로 바꿔 비교한다.
     * MySQL은 FULL OUTER JOIN이 없어서 양쪽 가맹점을 UNION으로 모은 뒤 LEFT JOIN한다.
     */
    @Query(value = """
            WITH truth AS (
                SELECT merchant_id, SUM(CASE type WHEN 'APPROVED' THEN amount ELSE -amount END) AS amount
                FROM payment.payment_ledger
                WHERE DATE(CONVERT_TZ(occurred_at, '+00:00', '+09:00')) = :date
                GROUP BY merchant_id
            ), booked AS (
                SELECT merchant_id, SUM(amount) AS amount FROM (
                    SELECT merchant_id, amount FROM settlement WHERE settlement_date = :date
                    UNION ALL
                    SELECT merchant_id, amount FROM settlement_adjustment WHERE original_date = :date
                ) b GROUP BY merchant_id
            ), merchants AS (
                SELECT merchant_id FROM truth UNION SELECT merchant_id FROM booked
            )
            SELECT m.merchant_id AS merchantId,
                   CAST(COALESCE(t.amount, 0) AS SIGNED) AS truth,
                   CAST(COALESCE(b.amount, 0) AS SIGNED) AS booked
            FROM merchants m
            LEFT JOIN truth t ON t.merchant_id = m.merchant_id
            LEFT JOIN booked b ON b.merchant_id = m.merchant_id
            ORDER BY m.merchant_id
            """, nativeQuery = true)
    List<ReconciliationRow> reconcile(LocalDate date);
}
