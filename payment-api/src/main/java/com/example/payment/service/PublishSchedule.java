package com.example.payment.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

import com.example.settlement.common.PaymentEvent;

/**
 * 이벤트마다 생성 시점부터 언제 발행할지 정한 계획.
 *
 * <p>ratePerSec가 있으면 i번째 이벤트를 i / ratePerSec초 뒤에 보내고, lateRatio 비율은 발생 시각은 그대로 둔 채
 * minDelaySec~maxDelaySec를 더 늦춘다. 발행 방식(outbox, 직접 발행)과 무관하게 같은 계획을 쓴다.
 *
 * @param delays 이벤트 순서와 같은 순서의 발행 지연
 * @param late   늦게 보내기로 한 이벤트 수
 */
public record PublishSchedule(List<Duration> delays, int late) {

    public static PublishSchedule plan(List<PaymentEvent> events, GeneratePaymentsCommand command) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        long intervalMicros = command.ratePerSec() > 0 ? 1_000_000L / command.ratePerSec() : 0;
        List<Duration> delays = new ArrayList<>(events.size());
        int late = 0;
        for (int i = 0; i < events.size(); i++) {
            Duration delay = Duration.ofNanos(i * intervalMicros * 1000);
            if (random.nextDouble() < command.lateRatio()) {
                late++;
                delay = delay.plusSeconds(random.nextLong(command.minDelaySec(), command.maxDelaySec() + 1L));
            }
            delays.add(delay);
        }
        return new PublishSchedule(delays, late);
    }
}
