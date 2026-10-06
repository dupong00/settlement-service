package com.example.payment.dto;

import com.example.payment.service.GeneratePaymentsResult;

/**
 * 결제 이벤트 생성 결과.
 *
 * @param events 생성한 이벤트 수 (승인 + 취소)
 * @param late   발행을 늦춘 이벤트 수
 */
public record GeneratePaymentsResponse(int events, int late) {

    /**
     * 서비스 결과로 응답을 만든다.
     *
     * @param result 서비스 결과
     * @return 응답
     */
    public static GeneratePaymentsResponse from(GeneratePaymentsResult result) {
        return new GeneratePaymentsResponse(result.events(), result.late());
    }
}
