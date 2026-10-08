package com.example.payment.config;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 결제 이벤트 발행 설정 ({@code payment.*}).
 *
 * @param publishMode 발행 방식
 * @param outbox      outbox 릴레이 설정
 */
@ConfigurationProperties("payment")
public record PaymentProperties(PublishMode publishMode, Outbox outbox) {

    public enum PublishMode {
        /** 원장과 outbox를 한 트랜잭션에 쓰고 릴레이가 발행한다 */
        OUTBOX,
        /** 원장을 저장한 뒤 메모리 스케줄러가 바로 발행한다. 비교 실험용으로 남긴 이전 방식 */
        DIRECT
    }

    /**
     * @param pollInterval       outbox 조회 간격
     * @param batchSize          한 번에 읽어 보낼 행 수
     * @param pauseBeforeDelete  실험용 장애 주입. 발행 응답을 받은 뒤 행을 지우기 전에 이만큼 멈춘다. 운영에서는 0
     */
    public record Outbox(Duration pollInterval, int batchSize, Duration pauseBeforeDelete) {
    }
}
