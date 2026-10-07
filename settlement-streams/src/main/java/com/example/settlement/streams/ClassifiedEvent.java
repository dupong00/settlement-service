package com.example.settlement.streams;

import com.example.settlement.common.PaymentEvent;

/**
 * {@link LateEventClassifier}가 판정한 결과. 같은 task 안에서만 쓰고 토픽에 쓰지 않으므로 Serde가 없다.
 *
 * @param event 결제 이벤트
 * @param late  grace를 넘겨 이미 닫힌 윈도우에 속하면 true
 */
public record ClassifiedEvent(PaymentEvent event, boolean late) {
}
