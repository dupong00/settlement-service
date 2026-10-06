package com.example.settlement.common;

import java.time.Instant;
import java.util.UUID;

/**
 * 결제 승인·취소 이벤트.
 *
 * <p>payment-api가 {@code payment-events} 토픽에 발행하고 settlement-streams가 읽는다.
 * 정산 일자는 Kafka 레코드의 발행 시각이 아니라 {@code occurredAt}으로 정한다.
 *
 * @param eventId    이벤트 하나를 구분하는 값. 중복 처리 판단에 쓴다
 * @param paymentId  결제 하나를 구분하는 값. 승인과 취소가 같은 값을 가지며 Kafka 메시지 키로 쓴다
 * @param merchantId 정산 단위인 가맹점
 * @param type       승인 또는 취소
 * @param amount     결제 금액. 취소도 양수로 담는다
 * @param occurredAt 결제가 실제로 일어난 시각
 */
public record PaymentEvent(UUID eventId, String paymentId, String merchantId, Type type, long amount, Instant occurredAt) {

    public enum Type {
        APPROVED,
        CANCELED
    }

    /**
     * @return 승인이면 금액, 취소면 음수 금액
     */
    public long signedAmount() {
        return type == Type.CANCELED ? -amount : amount;
    }
}
