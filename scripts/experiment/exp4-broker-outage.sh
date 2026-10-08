#!/usr/bin/env bash
# 실험 4-3: 결제를 발행하는 도중 Kafka 브로커 3대를 모두 150초 멈춘다
# direct는 Producer 버퍼의 이벤트가 delivery.timeout.ms(기본 120초)를 넘겨 버려지고, outbox는 브로커가 돌아오면 이어서 보낸다
# Streams 장애와 섞이지 않도록 브로커를 멈추기 전에 Streams를 정상 종료하고 브로커가 돌아온 뒤 다시 띄운다
# 사용: ./scripts/experiment/exp4-broker-outage.sh direct|outbox <회차>
source "$(dirname "$0")/lib.sh"
MODE=${1:?direct or outbox}
RUN=${2:-1}
OUT=docs/evidence/exp4-broker-outage/$MODE/run-$RUN
rm -rf "$OUT"; mkdir -p "$OUT"
export PAYMENT_ARGS="--payment.publish-mode=$MODE"
OUTAGE_SEC=150

reset_all
start_apis "$OUT"
start_streams 0 "$OUT/streams-1.log" >/dev/null
wait_running "$OUT/streams-1.log"
generate '{"count":54000,"base":"'"$WINDOW_DATE"'T23:57:00+09:00","spreadSec":300,"lateRatio":0,"ratePerSec":198}' | tee "$OUT/generate.log"

sleep 60
pkill -f "$STREAMS_JAR"; sleep 10
log "브로커 3대 정지 (${OUTAGE_SEC}s)" | tee -a "$OUT/generate.log"
docker compose stop kafka1 kafka2 kafka3 >/dev/null 2>&1
# 정지 중에도 결제 저장 요청은 성공하는지 본다
generate '{"count":100,"base":"'"$WINDOW_DATE"'T23:58:00+09:00","spreadSec":60,"lateRatio":0}' | tee -a "$OUT/generate.log"
sleep $OUTAGE_SEC
docker compose start kafka1 kafka2 kafka3 >/dev/null 2>&1
log "브로커 재시작, outbox 남은 행 $(mysql_q "SELECT COUNT(*) FROM payment.outbox")" | tee -a "$OUT/generate.log"
sleep 20
start_streams 0 "$OUT/streams-2.log" >/dev/null
wait_running "$OUT/streams-2.log"

[ "$MODE" = outbox ] && wait_outbox_empty
sleep 90
wait_streams_caught_up
sleep 35
echo "payment-api 전송 시간 초과 로그 $(grep -cE "TimeoutException|Expiring [0-9]+ record" "$OUT/payment-api.log" || true)줄" | tee "$OUT/producer-timeouts.txt"
summarize_reconcile "$OUT"
stop_all
