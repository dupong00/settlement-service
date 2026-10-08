package com.example.settlement.streams;

import java.time.Duration;
import java.util.Map;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.EmitStrategy;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindowedKStream;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.kstream.Windows;
import org.apache.kafka.streams.kstream.internals.TimeWindow;
import org.apache.kafka.streams.state.Stores;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.util.unit.DataSize;

import com.example.settlement.common.JsonSerde;
import com.example.settlement.common.PaymentEvent;
import com.example.settlement.common.SettlementClosed;
import com.example.settlement.common.Topics;

import tools.jackson.databind.json.JsonMapper;

/**
 * 결제 이벤트를 가맹점별 일 정산으로 마감하는 토폴로지.
 *
 * <p>payment-events를 읽어(consume) 가맹점별로 재파티셔닝하고, KST 1일 윈도우로 합산한 뒤,
 * 윈도우가 닫힐 때 한 번만 settlement-closed로 내보낸다(produce). 이미 닫힌 윈도우에 속한 이벤트는 late-events로 보낸다.
 */
@Configuration
@EnableKafkaStreams
public class SettlementTopology {

    private static final Logger log = LoggerFactory.getLogger(SettlementTopology.class);

    /**
     * 토폴로지를 구성한다.
     *
     * @param builder          스프링이 만든 StreamsBuilder
     * @param json             이벤트 직렬화에 쓸 JsonMapper
     * @param grace            윈도우 끝 이후 늦은 이벤트를 받아줄 시간 ({@code settlement.grace})
     * @param boundary         일 윈도우 경계 기준 ({@code settlement.window-boundary})
     * @param suppressMaxBytes suppress 버퍼 상한 ({@code settlement.suppress-max-bytes})
     * @param dedupeEnabled    eventId 중복 제거 여부 ({@code settlement.dedupe.enabled}). 끄는 건 비교 실험용
     * @param dedupeRetention  본 eventId를 기억하는 기간(stream time 기준) ({@code settlement.dedupe.retention})
     * @param emitMode         확정 합계를 내보내는 방식 ({@code settlement.emit-mode})
     * @return payment-events 입력 스트림
     */
    @Bean
    KStream<String, PaymentEvent> paymentEvents(StreamsBuilder builder, JsonMapper json,
                                                @Value("${settlement.grace}") Duration grace,
                                                @Value("${settlement.window-boundary}") WindowBoundary boundary,
                                                @Value("${settlement.suppress-max-bytes}") DataSize suppressMaxBytes,
                                                @Value("${settlement.dedupe.enabled}") boolean dedupeEnabled,
                                                @Value("${settlement.dedupe.retention}") Duration dedupeRetention,
                                                @Value("${settlement.emit-mode}") EmitMode emitMode) {
        JsonSerde<PaymentEvent> eventSerde = new JsonSerde<>(json, PaymentEvent.class);
        JsonSerde<SettlementClosed> closedSerde = new JsonSerde<>(json, SettlementClosed.class);
        Windows<TimeWindow> windows = boundary.dailyWindows(grace);

        KStream<String, PaymentEvent> events = builder.stream(Topics.PAYMENT_EVENTS,
                Consumed.with(Serdes.String(), eventSerde).withTimestampExtractor(new OccurredAtTimestampExtractor()));

        KStream<String, PaymentEvent> unique = events;
        if (dedupeEnabled) {
            // 윈도우 크기는 의미가 없어 1ms로 둔다. 같은 eventId는 같은 발생 시각에 한 번만 저장된다
            builder.addStateStore(Stores.windowStoreBuilder(
                    Stores.persistentWindowStore(EventIdDeduplicator.STORE, dedupeRetention, Duration.ofMillis(1), false),
                    Serdes.String(), Serdes.Long()));
            unique = events.processValues(EventIdDeduplicator::new, Named.as("dedupe-event-id"), EventIdDeduplicator.STORE);
        }

        // 키를 paymentId에서 merchantId로 바꾸면 내부 repartition 토픽을 거쳐 같은 가맹점이 한 partition에 모인다.
        // 늦은 이벤트 판정을 집계와 같은 서브토폴로지에 두려고 repartition을 먼저 명시한다
        Map<String, KStream<String, ClassifiedEvent>> branches = unique
                .selectKey((paymentId, event) -> event.merchantId())
                .repartition(Repartitioned.<String, PaymentEvent>as("by-merchant")
                        .withKeySerde(Serdes.String()).withValueSerde(eventSerde))
                .processValues(() -> new LateEventClassifier(windows), Named.as("classify-late"))
                .split(Named.as("route-"))
                .branch((merchantId, classified) -> classified.late(), Branched.as("late"))
                .defaultBranch(Branched.as("on-time"));

        // 집계가 버리기 전에 같은 기준으로 골라낸 이벤트. settlement-api가 다음 정산의 보정으로 쌓는다
        branches.get("route-late")
                .mapValues(ClassifiedEvent::event)
                .to(Topics.LATE_EVENTS, Produced.with(Serdes.String(), eventSerde));

        TimeWindowedKStream<String, PaymentEvent> windowed = branches.get("route-on-time")
                .mapValues(ClassifiedEvent::event)
                .groupByKey(Grouped.with(Serdes.String(), eventSerde))
                .windowedBy(windows);
        if (emitMode == EmitMode.ON_WINDOW_CLOSE) {
            windowed = windowed.emitStrategy(EmitStrategy.onWindowClose());
        }
        KTable<Windowed<String>, Long> sums = windowed.aggregate(() -> 0L,
                (merchantId, event, sum) -> sum + event.signedAmount(), Materialized.with(Serdes.String(), Serdes.Long()));

        KStream<Windowed<String>, Long> closed = emitMode == EmitMode.ON_WINDOW_CLOSE
                ? sums.toStream()
                // 윈도우가 닫히기 전 중간 합계는 내보내지 않는다.
                // 버퍼가 차면 미확정 합계를 내보내는 대신 멈춘다. 잘못된 정산 금액보다 마감 지연이 낫다
                : sums.suppress(Suppressed.untilWindowCloses(
                                Suppressed.BufferConfig.maxBytes(suppressMaxBytes.toBytes()).shutDownWhenFull())
                        .withName("settlement-final")).toStream();

        closed.map((window, sum) -> {
                    log.info("정산 마감 발행 merchantId={} windowEnd={} amount={}",
                            window.key(), window.window().endTime(), sum);
                    return KeyValue.pair(window.key(), new SettlementClosed(
                            window.key(), window.window().startTime(), window.window().endTime(), sum));
                })
                .to(Topics.SETTLEMENT_CLOSED, Produced.with(Serdes.String(), closedSerde));

        return events;
    }
}
