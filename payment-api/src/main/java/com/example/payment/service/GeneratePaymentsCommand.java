package com.example.payment.service;

import java.time.OffsetDateTime;

/**
 * base부터 spreadSec 사이에 결제 count건을 만든다.
 * lateRatio 비율의 이벤트는 발생 시각은 그대로 두고 발행만 minDelaySec~maxDelaySec 늦춘다.
 */
public record GeneratePaymentsCommand(int count, int merchants, OffsetDateTime base, int spreadSec,
                                      double cancelRatio, double lateRatio, int minDelaySec, int maxDelaySec,
                                      int ratePerSec) {
}
