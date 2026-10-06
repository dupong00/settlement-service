package com.example.settlement.streams;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

import com.example.settlement.common.PaymentEvent;

/**
 * 결제 발생 시각을 레코드 시각으로 쓰는 TimestampExtractor.
 *
 * <p>Kafka 레코드에 기본으로 붙는 시각은 발행 시각이라, 늦게 발행된 결제가 다음 날 정산에 들어갈 수 있다.
 * 이 값으로 바꾸면 윈도우 배정과 stream time이 모두 결제 발생 시각을 따른다.
 */
public class OccurredAtTimestampExtractor implements TimestampExtractor {

    /**
     * 레코드 시각을 반환한다.
     *
     * @param record        역직렬화된 레코드
     * @param partitionTime 이 partition에서 지금까지 본 가장 늦은 레코드 시각
     * @return 결제 이벤트면 발생 시각, 아니면 partitionTime
     */
    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        if (record.value() instanceof PaymentEvent event) {
            return event.occurredAt().toEpochMilli();
        }
        return partitionTime;
    }
}
