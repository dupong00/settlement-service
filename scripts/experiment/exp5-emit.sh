#!/usr/bin/env bash
# 실험 5: 확정 합계를 내보내는 방식에 따른 마감 지연과 changelog 쓰기
# grace 5분 고정, 늦은 발행 없음. 가장 최근 KST 자정 기준 23:57~00:07 결제를 초당 44건(결제 시각과 1:1)으로 발행한다
# 사용: ./scripts/experiment/exp5-emit.sh <이름> [settlement-streams 스프링 인자...]
source "$(dirname "$0")/lib.sh"
NAME=${1:?name}; shift
OUT=docs/evidence/exp5-emit/$NAME
rm -rf "$OUT"; mkdir -p "$OUT"
echo "$*" > "$OUT/args.txt"

reset_all
start_apis "$OUT"
start_streams 0 "$OUT/streams.log" --settlement.grace=PT5M "$@" >/dev/null
wait_running "$OUT/streams.log"
generate '{"count":24000,"base":"'"$WINDOW_DATE"'T23:57:00+09:00","spreadSec":600,"lateRatio":0,"ratePerSec":44}' | tee "$OUT/generate.log"
sleep 630
wait_outbox_empty
wait_streams_caught_up
sleep 35

# changelog 토픽별 실제 레코드 수. 트랜잭션 마커가 offset을 차지하므로 offset 대신 read_committed로 읽어 센다
for t in $($KAFKA/kafka-topics.sh --bootstrap-server kafka1:9092 --list | grep '^settlement-streams-.*-changelog$'); do
  n=$($KAFKA/kafka-console-consumer.sh --bootstrap-server kafka1:9092 --topic "$t" --from-beginning \
        --isolation-level read_committed --timeout-ms 15000 2>&1 >/dev/null | sed -nE 's/.*Processed a total of ([0-9]+) messages.*/\1/p')
  echo "$t ${n:-0}"
done | tee "$OUT/changelog.txt"

grep -h "윈도우 닫힘 시각을 지남\|정산 마감 발행" "$OUT/streams.log" > "$OUT/close-timeline.log" || true
summarize_reconcile "$OUT"
python3 - "$OUT" "$WINDOW_DATE" <<'PY' | tee -a "$OUT/summary.txt"
import statistics, sys
from datetime import datetime, date, timedelta
from pathlib import Path
out = Path(sys.argv[1])
end = (date.fromisoformat(sys.argv[2]) + timedelta(days=0)).isoformat() + "T15:00:00Z"
wall = lambda l: datetime.fromisoformat(l.split()[0])
lines = (out / "close-timeline.log").read_text().splitlines()
closes = [wall(l) for l in lines if "닫힘 시각을 지남" in l and f"windowEnd={end}" in l]
emits = [wall(l) for l in lines if "정산 마감 발행" in l and f"windowEnd={end}" in l]
if closes and emits:
    d = [(e - min(closes)).total_seconds() for e in emits]
    print(f"윈도우 닫힘(stream time = 자정 + grace) 뒤 마감 발행까지: 최소 {min(d):.1f}s / 중앙 {statistics.median(d):.1f}s / 최대 {max(d):.1f}s, 발행 {len(emits)}건")
else:
    print(f"측정 실패 closes={len(closes)} emits={len(emits)}")
PY
stop_all
