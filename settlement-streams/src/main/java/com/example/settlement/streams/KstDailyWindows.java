package com.example.settlement.streams;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.Map;

import org.apache.kafka.streams.kstream.Windows;
import org.apache.kafka.streams.kstream.internals.TimeWindow;

/**
 * KST 자정부터 다음 날 자정까지를 하나로 묶는 1일 윈도우.
 *
 * <p>{@code TimeWindows.ofSizeAndGrace(Duration.ofDays(1), ...)}는 epoch(1970-01-01T00:00Z)부터 24시간씩 자르기 때문에
 * 경계가 UTC 자정, 즉 KST 09:00이 된다. 그러면 KST 00~09시 결제가 전날 정산에 들어가므로 경계를 KST 자정으로 옮긴다.
 *
 * <p>한국은 서머타임이 없어 하루가 항상 24시간이므로 {@link #size()}를 고정값으로 둔다.
 * 서머타임이 있는 시간대라면 하루 길이가 23·25시간인 날이 생겨 고정 크기를 쓸 수 없다.
 */
public class KstDailyWindows extends Windows<TimeWindow> {

    private static final ZoneId KST = ZoneId.of("Asia/Seoul");
    private static final long DAY_MS = Duration.ofDays(1).toMillis();

    private final long graceMs;

    /**
     * 윈도우를 만든다.
     *
     * @param grace 윈도우가 끝난 뒤 늦게 도착한 이벤트를 더 받아줄 시간
     */
    public KstDailyWindows(Duration grace) {
        this.graceMs = grace.toMillis();
    }

    /**
     * 주어진 시각이 속한 윈도우를 반환한다.
     *
     * @param timestamp 레코드 시각(ms). {@link OccurredAtTimestampExtractor}가 넣은 결제 발생 시각이다
     * @return 윈도우 시작 시각(ms)을 키로 하는 윈도우 한 개
     */
    @Override
    public Map<Long, TimeWindow> windowsFor(long timestamp) {
        LocalDate date = Instant.ofEpochMilli(timestamp).atZone(KST).toLocalDate();
        long start = date.atStartOfDay(KST).toInstant().toEpochMilli();
        long end = date.plusDays(1).atStartOfDay(KST).toInstant().toEpochMilli();
        return Map.of(start, new TimeWindow(start, end));
    }

    /**
     * 윈도우 길이를 반환한다.
     *
     * @return 하루(ms)
     */
    @Override
    public long size() {
        return DAY_MS;
    }

    /**
     * 윈도우 끝 이후 늦은 이벤트를 받아주는 시간을 반환한다.
     *
     * <p>stream time이 윈도우 끝 + grace를 넘으면 윈도우가 닫히고, 그 뒤 도착한 이벤트는 버려진다.
     *
     * @return grace(ms)
     */
    @Override
    public long gracePeriodMs() {
        return graceMs;
    }
}
