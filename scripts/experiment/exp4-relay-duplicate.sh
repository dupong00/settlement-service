#!/usr/bin/env bash
# 실험 4-2: outbox 릴레이가 발행 응답을 받은 뒤 outbox 행을 지우기 전에 payment-api를 kill -9로 죽인다
# 재시작하면 지우지 못한 행을 다시 보내므로 같은 eventId가 payment-events에 두 번 들어간다
# Streams의 eventId 중복 제거를 끈 경우(false)와 켠 경우(true)를 비교한다
# 사용: ./scripts/experiment/exp4-relay-duplicate.sh true|false <회차>
source "$(dirname "$0")/lib.sh"
DEDUPE=${1:?true or false}
RUN=${2:-1}
OUT=docs/evidence/exp4-relay-duplicate/dedupe-$DEDUPE/run-$RUN
rm -rf "$OUT"; mkdir -p "$OUT"
# 발행 후 삭제 전 3초 멈추게 해, 이 구간에 죽이면 중복이 반드시 생기게 한다
export PAYMENT_ARGS="--payment.publish-mode=outbox --payment.outbox.pause-before-delete=3s"

reset_all
start_apis "$OUT"
start_streams 0 "$OUT/streams.log" --settlement.dedupe.enabled="$DEDUPE" >/dev/null
wait_running "$OUT/streams.log"
generate '{"count":54000,"base":"'"$WINDOW_DATE"'T23:57:00+09:00","spreadSec":300,"lateRatio":0,"ratePerSec":198}' | tee "$OUT/generate.log"

sleep 60
# 장애 주입 로그가 찍힌 직후(삭제 전 대기 중)에 죽인다
BEFORE=$(grep -c "실험용 장애 주입" "$OUT/payment-api.log" || true)
until [ "$(grep -c "실험용 장애 주입" "$OUT/payment-api.log" || true)" -gt "$BEFORE" ]; do sleep 0.2; done
sleep 1
PID=$(pgrep -f "$PAYMENT_JAR")
log "kill -9 payment-api pid=$PID (발행 후 삭제 전 대기 중), outbox 남은 행 $(mysql_q "SELECT COUNT(*) FROM payment.outbox")" | tee -a "$OUT/generate.log"
kill -9 "$PID"
sleep 5
# 재시작 때는 장애 주입을 끄고 나머지를 보낸다
PAYMENT_ARGS="--payment.publish-mode=outbox" start_payment_api "$OUT/payment-api.log" >/dev/null
wait_http http://localhost:8080/
log "payment-api restarted" | tee -a "$OUT/generate.log"

wait_outbox_empty
sleep 30
wait_streams_caught_up
sleep 35
echo "Streams가 걸러낸 중복 $(grep -c "중복 이벤트 제외" "$OUT/streams.log" || true)건" | tee "$OUT/dedupe.txt"
summarize_reconcile "$OUT"
stop_all
