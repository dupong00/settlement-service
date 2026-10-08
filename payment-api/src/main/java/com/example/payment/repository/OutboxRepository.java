package com.example.payment.repository;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import com.example.settlement.common.PaymentEvent;

import lombok.RequiredArgsConstructor;

/**
 * outbox 테이블 접근. 건수가 많아 JPA 대신 JDBC 배치로 쓴다(IDENTITY 키 엔티티는 Hibernate가 배치 삽입을 하지 않는다).
 *
 * <p>시각은 UTC로 저장한다. Connector/J는 {@link java.sql.Timestamp}를 JVM 시간대로 바꾸므로
 * 시간대 변환이 없는 {@link LocalDateTime}(UTC 기준)으로 읽고 쓴다.
 */
@Repository
@RequiredArgsConstructor
public class OutboxRepository {

    private final NamedParameterJdbcTemplate jdbc;

    /**
     * @param id    outbox 행 id. 발행 뒤 지울 때 쓴다
     * @param event 원장에서 읽어 만든 이벤트
     */
    public record Row(long id, PaymentEvent event) {
    }

    public void insert(List<UUID> eventIds, List<Instant> availableAt) {
        Map<String, Object>[] params = new Map[eventIds.size()];
        for (int i = 0; i < eventIds.size(); i++) {
            params[i] = Map.of("eventId", eventIds.get(i).toString(), "availableAt", utc(availableAt.get(i)));
        }
        jdbc.batchUpdate("INSERT INTO outbox (event_id, available_at) VALUES (:eventId, :availableAt)", params);
    }

    /** 발행 시각이 된 행을 발행 순서(available_at, id)대로 읽는다 */
    public List<Row> findReady(int limit) {
        return jdbc.query("""
                SELECT o.id, l.event_id, l.payment_id, l.merchant_id, l.type, l.amount, l.occurred_at
                FROM outbox o JOIN payment_ledger l ON l.event_id = o.event_id
                WHERE o.available_at <= UTC_TIMESTAMP(6)
                ORDER BY o.available_at, o.id
                LIMIT :limit
                """, Map.of("limit", limit), (rs, n) -> new Row(rs.getLong("id"), new PaymentEvent(
                UUID.fromString(rs.getString("event_id")), rs.getString("payment_id"), rs.getString("merchant_id"),
                PaymentEvent.Type.valueOf(rs.getString("type")), rs.getLong("amount"),
                rs.getObject("occurred_at", LocalDateTime.class).toInstant(ZoneOffset.UTC))));
    }

    public void deleteAll(List<Long> ids) {
        jdbc.update("DELETE FROM outbox WHERE id IN (:ids)", Map.of("ids", ids));
    }

    private static LocalDateTime utc(Instant instant) {
        return LocalDateTime.ofInstant(instant, ZoneOffset.UTC);
    }
}
