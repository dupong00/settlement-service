#!/usr/bin/env bash
# 실험 2: grace 비교. 결제 발생 시각과 발행 시각이 1:1로 흐르도록 천천히 발행해 stream time이 벽시계처럼 움직이게 하고,
# 1%의 이벤트만 1~10분 늦게 발행한다. 그러면 늦은 발행 1~10분이 그대로 event time 기준 1~10분 지연이 된다
# 사용: ./scripts/experiment/exp2-grace.sh <grace 분>
source "$(dirname "$0")/lib.sh"
GRACE_MIN=${1:?grace minutes}
OUT=docs/evidence/exp2-grace/grace-${GRACE_MIN}m
rm -rf "$OUT"; mkdir -p "$OUT"

# 환경 변수로 바꿀 수 있다 (짧은 점검 실행용)
OUT=${OUT_DIR:-$OUT}
BASE=${BASE:-2026-10-01T23:50:00+09:00}
SPREAD_SEC=${SPREAD_SEC:-1380}       # 10/1 23:50 ~ 10/2 00:13. stream time이 자정 + 10분(가장 큰 grace)을 넘어야 10/1 윈도우가 닫힌다
COUNT=${COUNT:-55000}                # 취소 10%를 더하면 이벤트 약 60,500건
RATE=${RATE:-44}                     # 60,500 / 1,380초. 발생 시각 흐름과 발행 속도를 맞춘다
LATE_RATIO=${LATE_RATIO:-0.01}
MAX_DELAY_SEC=${MAX_DELAY_SEC:-600}
rm -rf "$OUT"; mkdir -p "$OUT"

reset_all
start_apis "$OUT"
start_streams 0 "$OUT/streams.log" --settlement.grace="PT${GRACE_MIN}M" >/dev/null
wait_running "$OUT/streams.log"

log "generate grace=${GRACE_MIN}m" | tee "$OUT/generate.log"
generate "{\"count\":$COUNT,\"base\":\"$BASE\",\"spreadSec\":$SPREAD_SEC,\"lateRatio\":$LATE_RATIO,\"minDelaySec\":60,\"maxDelaySec\":$MAX_DELAY_SEC,\"ratePerSec\":$RATE}" | tee -a "$OUT/generate.log"
# 마지막 결제 발행 + 가장 늦은 지연 + 여유
sleep $((SPREAD_SEC + MAX_DELAY_SEC + 60))
wait_streams_caught_up
sleep 15
log "done" | tee -a "$OUT/generate.log"

reconcile 2026-10-01 | tee "$OUT/reconcile-2026-10-01.json"
{
  echo "# payment_ledger 전체 건수"
  mysql_q "SELECT COUNT(*) FROM payment.payment_ledger"
  echo "# 10/1 정산 (가맹점 수, 금액, 첫 closed_at, 마지막 closed_at)"
  mysql_q "SELECT COUNT(*), SUM(amount), MIN(closed_at), MAX(closed_at) FROM settlement.settlement WHERE settlement_date='2026-10-01'"
  echo "# 보정 (original_date, 건수, 금액)"
  mysql_q "SELECT original_date, COUNT(*), SUM(amount) FROM settlement.settlement_adjustment GROUP BY original_date"
} | tee "$OUT/db.txt"
grep -h "grace 이후 도착" "$OUT/streams.log" > "$OUT/late.log" || true
grep -h "stream time이 윈도우 끝을 지남\|정산 마감 발행" "$OUT/streams.log" > "$OUT/close-timeline.log" || true
grep -h "streams 지표" "$OUT/streams.log" > "$OUT/metrics.log" || true
python3 scripts/experiment/summarize_exp2.py "$OUT" | tee "$OUT/summary.txt"
stop_all
