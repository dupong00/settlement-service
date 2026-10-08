#!/usr/bin/env bash
# 실험 3-0: 처리량. Streams를 끈 채 payment-events에 이벤트를 미리 쌓고, Streams를 띄워 두 소비 지점
# (payment-events, repartition)의 lag이 0이 될 때까지 걸린 시간을 잰다
# 사용: ./scripts/experiment/exp3-throughput.sh at_least_once|exactly_once_v2 <회차>
source "$(dirname "$0")/lib.sh"
GUARANTEE=${1:?processing.guarantee}
RUN=${2:-1}
OUT=docs/evidence/exp3-throughput/$GUARANTEE/run-$RUN
rm -rf "$OUT"; mkdir -p "$OUT"

reset_all
start_apis "$OUT"
generate '{"count":500000,"merchants":200,"base":"2026-10-01T12:00:00+09:00","spreadSec":3600,"lateRatio":0}' | tee "$OUT/generate.log"
EVENTS=$(mysql_q "SELECT COUNT(*) FROM payment.payment_ledger")
# 발행이 다 끝날 때까지 기다린다
for _ in $(seq 1 300); do
  END=$($KAFKA/kafka-get-offsets.sh --bootstrap-server kafka1:9092 --topic payment-events --time -1 | awk -F: '{s += $3} END {print s + 0}')
  [ "$END" -ge "$EVENTS" ] && break
  sleep 1
done
log "payment-events ${END}건 적재" | tee -a "$OUT/generate.log"

# lag은 커밋 주기(at_least_once 30초, exactly_once_v2 100ms)만큼 늦게 줄어 비교가 기운다.
# 대신 thread의 process-total(레코드 처리 수)을 0.1초마다 로그로 남겨, 처음 처리한 때부터 2 x 이벤트 수에 이른 때까지 잰다
start_streams 0 "$OUT/streams.log" --spring.kafka.streams.properties.processing.guarantee="$GUARANTEE" \
  --settlement.metrics-log-interval=100 >/dev/null
wait_running "$OUT/streams.log"
for _ in $(seq 1 600); do
  grep "streams 지표" "$OUT/streams.log" | tail -1 | grep -qE "process-total=([0-9]+)" && \
    [ "$(grep "streams 지표" "$OUT/streams.log" | tail -1 | sed -E 's/.*process-total=([0-9]+).*/\1/')" -ge $((EVENTS * 2)) ] && break
  sleep 1
done
grep "streams 지표" "$OUT/streams.log" > "$OUT/metrics.log"
python3 - "$EVENTS" "$OUT/metrics.log" <<'PY' | tee "$OUT/summary.txt"
import re, sys
from datetime import datetime
events = int(sys.argv[1])
rows = []
for line in open(sys.argv[2]):
    m = re.search(r"process-total=(\d+)", line)
    rows.append((datetime.fromisoformat(line.split()[0]), int(m.group(1))))
first = next(t for t, n in rows if n > 0)
done = next(t for t, n in rows if n >= events * 2)
elapsed = (done - first).total_seconds()
print(f"events={events} elapsed={elapsed:.2f}s throughput={events / elapsed:,.0f} events/s (로그 간격 0.1s)")
PY
stop_all
