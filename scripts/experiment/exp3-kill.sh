#!/usr/bin/env bash
# 실험 3-1: 자정 직전 Streams 인스턴스를 kill -9로 죽이고 다시 띄운 뒤 10/1 정산이 원본보다 얼마나 많은지 본다
# 사용: ./scripts/experiment/exp3-kill.sh at_least_once|exactly_once_v2 <회차>
source "$(dirname "$0")/lib.sh"
GUARANTEE=${1:?processing.guarantee}
RUN=${2:-1}
OUT=docs/evidence/exp3-kill/$GUARANTEE/run-$RUN
rm -rf "$OUT"; mkdir -p "$OUT"
ARGS=(--spring.kafka.streams.properties.processing.guarantee="$GUARANTEE")

# 가장 최근 KST 자정 기준 23:57 ~ 00:02 결제를 초당 약 200건씩 5분 동안 발행한다. 늦은 발행은 끈다
reset_all
start_apis "$OUT"
PID=$(start_streams 0 "$OUT/streams-1.log" "${ARGS[@]}")
wait_running "$OUT/streams-1.log"
generate '{"count":54000,"base":"'"$WINDOW_DATE"'T23:57:00+09:00","spreadSec":300,"lateRatio":0,"ratePerSec":198}' | tee "$OUT/generate.log"

# stream time이 23:59 무렵일 때 죽인다. 직전 커밋에서 얼마나 지났는지는 매번 달라지도록 0~29초를 더한다
WAIT=$((110 + RANDOM % 30))
sleep $WAIT
log "kill -9 pid=$PID (발행 시작 후 ${WAIT}s)" | tee -a "$OUT/generate.log"
kill -9 "$PID"
grep "정산 마감 발행\|윈도우 끝을 지남" "$OUT/streams-1.log" | tail -1 >> "$OUT/generate.log" || true
sleep 10
start_streams 0 "$OUT/streams-2.log" "${ARGS[@]}" >/dev/null
wait_running "$OUT/streams-2.log"
log "restarted" | tee -a "$OUT/generate.log"

sleep $((300 - WAIT + 20))
wait_streams_caught_up
sleep 10
reconcile "$WINDOW_DATE" | tee "$OUT/reconcile.json"
mysql_q "SELECT COUNT(*), SUM(amount) FROM payment.payment_ledger WHERE occurred_at < '$MIDNIGHT_UTC'" > "$OUT/truth.txt"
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
