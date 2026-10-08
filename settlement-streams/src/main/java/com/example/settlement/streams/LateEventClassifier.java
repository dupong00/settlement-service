package com.example.settlement.streams;

import java.time.Instant;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.kstream.Windows;
import org.apache.kafka.streams.kstream.internals.TimeWindow;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.example.settlement.common.PaymentEvent;

/**
 * 윈도우 집계 바로 앞에서 grace를 넘긴 이벤트를 골라내는 프로세서.
 *
 * <p>윈도우 집계는 grace를 넘긴 이벤트를 dropped-records 지표만 남기고 버린다. 버리기 전에 같은 기준으로 판정해
 * late-events로 보내면 보정 원장에 넣을 수 있다.
 *
 * <p>판정 기준은 집계 프로세서({@code KStreamWindowAggregate})와 똑같이 맞춘다. 집계 프로세서는 task의 stream time이 아니라
 * 자기가 본 레코드 시각의 최댓값({@code observedStreamTime})으로 판정하고, 이 값은 재시작·재할당 때 비어서 시작한다.
 * 이 프로세서도 같은 task에서 같은 레코드를 먼저 보고 같은 방식으로 최댓값을 쌓는다. 늦은 이벤트는 최댓값을 올리지 않으므로
 * 두 값은 항상 같고, 집계 프로세서의 dropped-records는 0으로 남는다.
 */
public class LateEventClassifier implements FixedKeyProcessor<String, PaymentEvent, ClassifiedEvent> {

    private static final Logger log = LoggerFactory.getLogger(LateEventClassifier.class);

    private final Windows<TimeWindow> windows;
    private FixedKeyProcessorContext<String, ClassifiedEvent> context;
    private long observedStreamTime = ConsumerRecord.NO_TIMESTAMP;

    /**
     * 프로세서를 만든다.
     *
     * @param windows 집계에 쓰는 것과 같은 윈도우. 윈도우 배정과 grace를 여기서 읽는다
     */
    public LateEventClassifier(Windows<TimeWindow> windows) {
        this.windows = windows;
    }

    @Override
    public void init(FixedKeyProcessorContext<String, ClassifiedEvent> context) {
        this.context = context;
    }

    @Override
    public void process(FixedKeyRecord<String, PaymentEvent> record) {
        long timestamp = record.timestamp();
        long previous = observedStreamTime;
        observedStreamTime = Math.max(observedStreamTime, timestamp);
        logWindowEndCrossed(previous, observedStreamTime);

        // 집계 프로세서와 같은 식. 윈도우 끝이 stream time - grace 이하면 이미 닫힌 윈도우다
        long windowCloseTime = observedStreamTime - windows.gracePeriodMs();
        boolean late = windows.windowsFor(timestamp).values().stream()
                .allMatch(window -> window.end() <= windowCloseTime);
        if (late) {
            log.info("grace 이후 도착 eventId={} merchantId={} occurredAt={} streamTime={} task={}",
                    record.value().eventId(), record.key(), Instant.ofEpochMilli(timestamp),
                    Instant.ofEpochMilli(observedStreamTime), context.taskId());
        }
        context.forward(record.withValue(new ClassifiedEvent(record.value(), late)));
    }

    // 확정 지연을 재려고 stream time이 윈도우 끝을 넘은 순간과, 윈도우 끝 + grace(윈도우가 닫히는 시각)를 넘은 순간을 남긴다
    private void logWindowEndCrossed(long previous, long current) {
        if (previous == ConsumerRecord.NO_TIMESTAMP) {
            return;
        }
        long grace = windows.gracePeriodMs();
        for (TimeWindow window : windows.windowsFor(previous).values()) {
            if (current >= window.end()) {
                log.info("stream time이 윈도우 끝을 지남 windowEnd={} streamTime={} task={}",
                        Instant.ofEpochMilli(window.end()), Instant.ofEpochMilli(current), context.taskId());
            }
        }
        // 이전 시각이 속한 윈도우뿐 아니라 직전 윈도우도 grace 안에서 닫힐 수 있다
        for (TimeWindow window : windows.windowsFor(previous - grace).values()) {
            long closeAt = window.end() + grace;
            if (previous < closeAt && current >= closeAt) {
                log.info("stream time이 윈도우 닫힘 시각을 지남 windowEnd={} closeAt={} streamTime={} task={}",
                        Instant.ofEpochMilli(window.end()), Instant.ofEpochMilli(closeAt), Instant.ofEpochMilli(current),
                        context.taskId());
            }
        }
    }
}
