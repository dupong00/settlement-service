package com.example.settlement.common;

import java.time.Instant;

/**
 * 윈도우가 닫힌 뒤 한 번 발행되는 가맹점별 확정 정산 금액.
 *
 * <p>settlement-streams가 {@code settlement-closed} 토픽에 발행하고 settlement-api가 저장한다.
 *
 * @param merchantId  가맹점
 * @param windowStart 집계 윈도우 시작 시각. 정산 일자는 이 값의 KST 날짜로 정한다
 * @param windowEnd   집계 윈도우 끝 시각 (미포함)
 * @param amount      윈도우 안 승인 금액 합에서 취소 금액 합을 뺀 값
 */
public record SettlementClosed(String merchantId, Instant windowStart, Instant windowEnd, long amount) {
}
