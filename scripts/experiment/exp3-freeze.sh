#!/usr/bin/env bash
# 실험 3-2: 인스턴스 두 대 중 하나를 kill -STOP으로 세션 시간보다 오래 멈춘다. 다른 인스턴스가 partition을 가져간 뒤
# kill -CONT로 깨우면, 멈췄던 인스턴스는 자기가 아직 주인이라고 알고 처리하던 레코드를 계속 쓴다(좀비)
# 사용: ./scripts/experiment/exp3-freeze.sh at_least_once|exactly_once_v2 <회차>
source "$(dirname "$0")/lib.sh"
GUARANTEE=${1:?processing.guarantee}
RUN=${2:-1}
OUT=docs/evidence/exp3-freeze/$GUARANTEE/run-$RUN
rm -rf "$OUT"; mkdir -p "$OUT"
# 세션 시간을 10초로 줄여 멈춤 감지와 재할당을 빨리 끝낸다
ARGS=(--spring.kafka.streams.properties.processing.guarantee="$GUARANTEE"
      --spring.kafka.streams.properties.session.timeout.ms=10000
      --spring.kafka.streams.properties.heartbeat.interval.ms=3000)
FREEZE_SEC=25

reset_all
start_apis "$OUT"
PID_A=$(start_streams 0 "$OUT/streams-a.log" "${ARGS[@]}")
wait_running "$OUT/streams-a.log"
start_streams 1 "$OUT/streams-b.log" "${ARGS[@]}" >/dev/null
wait_running "$OUT/streams-b.log"
sleep 10
generate '{"count":54000,"base":"'"$WINDOW_DATE"'T23:57:00+09:00","spreadSec":300,"lateRatio":0,"ratePerSec":198}' | tee "$OUT/generate.log"

WAIT=$((90 + RANDOM % 30))
sleep $WAIT
log "kill -STOP A pid=$PID_A (발행 시작 후 ${WAIT}s)" | tee -a "$OUT/generate.log"
kill -STOP "$PID_A"
sleep $FREEZE_SEC
log "kill -CONT A" | tee -a "$OUT/generate.log"
kill -CONT "$PID_A"

sleep $((300 - WAIT - FREEZE_SEC + 40))
wait_streams_caught_up
sleep 10
reconcile "$WINDOW_DATE" | tee "$OUT/reconcile.json"
mysql_q "SELECT COUNT(*), SUM(amount) FROM payment.payment_ledger WHERE occurred_at < '$MIDNIGHT_UTC'" > "$OUT/truth.txt"
# 깨어난 A가 받은 거절·재참여 기록
grep -hE "Fenced|fenced|InvalidProducerEpoch|ProducerFenced|CommitFailed|TaskMigrated|lost all its tasks|ILLEGAL_GENERATION|UNKNOWN_MEMBER_ID|transitioned to state|State transition" \
  "$OUT/streams-a.log" > "$OUT/a-after-wake.log" || true
python3 - "$OUT" <<'PY' | tee "$OUT/summary.txt"
import json, sys
from pathlib import Path
out = Path(sys.argv[1])
rec = json.loads((out / "reconcile.json").read_text())
count, amount = (out / "truth.txt").read_text().split()
over = [m for m in rec["mismatches"] if m["diff"] > 0]
print(f"원본 {rec['date']} {count}건 {int(amount):,}원")
print(f"diffSum {rec['diffSum']:,}원, 불일치 가맹점 {len(rec['mismatches'])}곳 (과다 {len(over)}곳)")
PY
stop_all
