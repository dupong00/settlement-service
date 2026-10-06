package com.example.settlement.streams;

import java.time.Duration;

import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windows;
import org.apache.kafka.streams.kstream.internals.TimeWindow;

/**
 * 일 정산 윈도우의 경계 기준. {@code settlement.window-boundary}로 고른다.
 *
 * <p>실험 1에서 수정 전({@link #UTC})과 수정 후({@link #KST})를 코드 변경 없이 비교하려고 둔다.
 */
public enum WindowBoundary {

    /** Kafka Streams 기본 {@link TimeWindows}. epoch 기준이라 경계가 UTC 자정, 즉 KST 09:00이다. */
    UTC {
        @Override
        Windows<TimeWindow> dailyWindows(Duration grace) {
            return TimeWindows.ofSizeAndGrace(Duration.ofDays(1), grace);
        }
    },

    /** KST 자정 경계. {@link KstDailyWindows}를 쓴다. */
    KST {
        @Override
        Windows<TimeWindow> dailyWindows(Duration grace) {
            return new KstDailyWindows(grace);
        }
    };

    /**
     * 이 경계 기준의 1일 윈도우를 만든다.
     *
     * @param grace 윈도우 끝 이후 늦은 이벤트를 받아줄 시간
     * @return 1일 윈도우
     */
    abstract Windows<TimeWindow> dailyWindows(Duration grace);
}
