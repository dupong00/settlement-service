package com.example.settlement.streams;

/**
 * 윈도우 확정 합계를 내보내는 방식. {@code settlement.emit-mode}로 고른다.
 */
public enum EmitMode {

    /**
     * 윈도우 집계는 갱신마다 내보내고 suppress가 윈도우가 닫힐 때까지 붙잡는다.
     * 집계 결과는 레코드 캐시에 모였다가 커밋 때 suppress로 내려가므로 확정이 최대 {@code commit.interval.ms}만큼 늦다.
     */
    SUPPRESS,

    /**
     * 윈도우 집계가 스스로 닫힌 윈도우만 내보낸다({@code EmitStrategy.onWindowClose()}, KIP-825).
     * suppress 버퍼와 그 changelog가 없고, 레코드를 처리할 때 1초 간격으로 닫힌 윈도우를 찾아 바로 내보낸다.
     *
     * <p>Kafka Streams는 이 방식을 {@code TimeWindows}, {@code SlidingWindows}에만 허용한다({@code KStreamWindowAggregate}).
     * 그래서 {@code window-boundary: KST}({@link KstDailyWindows})와 함께 쓰면 시작할 때 실패하고, UTC 경계에서만 쓸 수 있다.
     */
    ON_WINDOW_CLOSE
}
