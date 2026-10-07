#!/usr/bin/env bash
# 실험 1: 일 윈도우 경계. 같은 조건의 결제를 UTC 경계(Kafka 기본)와 KST 경계로 집계해 어느 날짜 정산에 들어가는지 본다
# 사용: ./scripts/experiment/exp1-window-boundary.sh UTC|KST
source "$(dirname "$0")/lib.sh"
BOUNDARY=${1:?UTC or KST}
OUT=docs/evidence/exp1-window-boundary/$(echo "$BOUNDARY" | tr A-Z a-z)
rm -rf "$OUT"; mkdir -p "$OUT"

reset_all
start_apis "$OUT"
start_streams 0 "$OUT/streams.log" --settlement.window-boundary="$BOUNDARY" >/dev/null
wait_running "$OUT/streams.log"

# http/experiment-1-window-boundary.http와 같은 묶음. 취소·지연은 꺼서 경계 효과만 본다
{
  log "A 10/1 23:50~23:59";  generate '{"count":300,"base":"2026-10-01T23:50:00+09:00","spreadSec":540,"cancelRatio":0,"lateRatio":0}'; sleep 10
  log "B 10/2 03:00~03:10";  generate '{"count":300,"base":"2026-10-02T03:00:00+09:00","spreadSec":600,"cancelRatio":0,"lateRatio":0}'; sleep 10
  log "C 10/2 09:01";        generate '{"count":200,"base":"2026-10-02T09:01:00+09:00","spreadSec":60,"cancelRatio":0,"lateRatio":0}'; sleep 10
  log "D 10/3 00:01";        generate '{"count":200,"base":"2026-10-03T00:01:00+09:00","spreadSec":60,"cancelRatio":0,"lateRatio":0}'
} | tee "$OUT/generate.log"
wait_streams_caught_up
sleep 10

for d in 2026-10-01 2026-10-02 2026-10-03; do
  echo "$d $(reconcile $d)"
done | tee "$OUT/reconcile.txt"

{
  echo "# 원본 결제 (KST 시 단위 묶음: 시각, 건수, 금액)"
  mysql_q "SELECT DATE_FORMAT(CONVERT_TZ(occurred_at,'+00:00','+09:00'),'%m-%d %H시') h, COUNT(*), SUM(amount)
           FROM payment.payment_ledger GROUP BY h ORDER BY h"
  echo "# 정산 (settlement_date, 윈도우 시작 UTC, 가맹점 수, 금액)"
  mysql_q "SELECT settlement_date, MIN(window_start), COUNT(*), SUM(amount) FROM settlement.settlement GROUP BY settlement_date ORDER BY settlement_date"
} | tee "$OUT/db.txt"
grep -h "정산 마감 발행" "$OUT/streams.log" > "$OUT/closed.log" || true
stop_all
