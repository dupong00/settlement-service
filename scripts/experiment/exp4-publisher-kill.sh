#!/usr/bin/env bash
# 실험 4-1: 결제를 발행하는 도중 payment-api를 kill -9로 죽이고 다시 띄운다
# direct는 메모리에 있던 발행 예약이 사라지고, outbox는 남은 행을 재시작 후 이어서 보낸다
# 사용: ./scripts/experiment/exp4-publisher-kill.sh direct|outbox <회차>
source "$(dirname "$0")/lib.sh"
MODE=${1:?direct or outbox}
RUN=${2:-1}
OUT=docs/evidence/exp4-publisher-kill/$MODE/run-$RUN
rm -rf "$OUT"; mkdir -p "$OUT"
export PAYMENT_ARGS="--payment.publish-mode=$MODE"

reset_all
start_apis "$OUT"
start_streams 0 "$OUT/streams.log" >/dev/null
wait_running "$OUT/streams.log"
generate '{"count":54000,"base":"'"$WINDOW_DATE"'T23:57:00+09:00","spreadSec":300,"lateRatio":0,"ratePerSec":198}' | tee "$OUT/generate.log"

WAIT=$((110 + RANDOM % 30))
sleep $WAIT
PID=$(pgrep -f "$PAYMENT_JAR")
log "kill -9 payment-api pid=$PID (발행 시작 후 ${WAIT}s), outbox 남은 행 $(mysql_q "SELECT COUNT(*) FROM payment.outbox")" | tee -a "$OUT/generate.log"
kill -9 "$PID"
sleep 10
start_payment_api "$OUT/payment-api.log" >/dev/null
wait_http http://localhost:8080/
log "payment-api restarted" | tee -a "$OUT/generate.log"

[ "$MODE" = outbox ] && wait_outbox_empty
# direct는 남은 예약이 없으므로 발행이 다시 일어나지 않는다. 발행 예정 시각까지 기다려 조건을 맞춘다
sleep $((300 - WAIT + 30))
# 자정 뒤 결제가 유실되면 stream time이 자정을 못 넘어 윈도우가 닫히지 않는다. 두 방식 모두 자정 뒤 결제를 조금 더 보내 닫는다
generate '{"count":200,"base":"'"$TODAY"'T00:03:00+09:00","spreadSec":30,"lateRatio":0,"cancelRatio":0}' | tee -a "$OUT/generate.log"
sleep 20
[ "$MODE" = outbox ] && wait_outbox_empty
wait_streams_caught_up
sleep 35
PUBLISHED=$($KAFKA/kafka-get-offsets.sh --bootstrap-server kafka1:9092 --topic payment-events --time -1 | awk -F: '{s += $3} END {print s + 0}')
echo "원장 $(mysql_q "SELECT COUNT(*) FROM payment.payment_ledger")건, payment-events ${PUBLISHED}건" | tee "$OUT/published.txt"
summarize_reconcile "$OUT"
stop_all
