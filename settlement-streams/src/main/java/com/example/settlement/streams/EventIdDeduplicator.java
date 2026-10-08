package com.example.settlement.streams;

import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.WindowStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.example.settlement.common.PaymentEvent;

/**
 * payment-events에 같은 eventId가 두 번 들어오면 두 번째부터 버린다.
 *
 * <p>payment-api의 outbox 릴레이는 보낸 뒤 outbox 행을 지우기 전에 죽으면 같은 이벤트를 다시 보낸다(최소 한 번).
 * exactly_once_v2는 Streams가 읽고 쓰는 구간만 지키므로 입력 토픽에 들어온 중복은 그대로 두 번 더한다. 그래서 집계 전에 거른다.
 *
 * <p>같은 이벤트는 키(paymentId)가 같아 같은 partition, 같은 task로 온다. 다시 파티셔닝하기 전에 둬서 repartition 토픽에도 중복이 쓰이지 않는다.
 * 본 eventId는 결제 발생 시각을 기준으로 윈도우 store에 넣어, stream time이 보관 기간을 지나면 알아서 지워지게 한다.
 */
public class EventIdDeduplicator implements FixedKeyProcessor<String, PaymentEvent, PaymentEvent> {

    public static final String STORE = "event-id-dedupe";

    private static final Logger log = LoggerFactory.getLogger(EventIdDeduplicator.class);

    private FixedKeyProcessorContext<String, PaymentEvent> context;
    private WindowStore<String, Long> seen;

    @Override
    public void init(FixedKeyProcessorContext<String, PaymentEvent> context) {
        this.context = context;
        this.seen = context.getStateStore(STORE);
    }

    @Override
    public void process(FixedKeyRecord<String, PaymentEvent> record) {
        String eventId = record.value().eventId().toString();
        // 중복은 결제 발생 시각까지 같으므로 그 시각 하나만 조회하면 된다
        if (seen.fetch(eventId, record.timestamp()) != null) {
            log.info("중복 이벤트 제외 eventId={} merchantId={} amount={} task={}",
                    eventId, record.value().merchantId(), record.value().signedAmount(), context.taskId());
            return;
        }
        seen.put(eventId, record.timestamp(), record.timestamp());
        context.forward(record);
    }
}
