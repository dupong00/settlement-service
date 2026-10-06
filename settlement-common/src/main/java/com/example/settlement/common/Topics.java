package com.example.settlement.common;

/** 서비스 사이에 쓰는 Kafka 토픽 이름. */
public final class Topics {

    /** 결제 승인·취소 이벤트. payment-api가 쓰고 settlement-streams가 읽는다. */
    public static final String PAYMENT_EVENTS = "payment-events";

    /** 마감된 가맹점별 일 정산. settlement-streams가 쓰고 settlement-api가 읽는다. */
    public static final String SETTLEMENT_CLOSED = "settlement-closed";

    /** grace 이후 도착해 마감에 반영되지 못한 결제 이벤트. settlement-api가 읽어 보정으로 쌓는다. */
    public static final String LATE_EVENTS = "late-events";

    private Topics() {
    }
}
