#!/usr/bin/env bash
# 실험 스크립트 공통 함수. 각 실험 스크립트가 source 한다
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

PAYMENT_JAR=payment-api/build/libs/payment-api-0.0.1-SNAPSHOT.jar
SETTLEMENT_JAR=settlement-api/build/libs/settlement-api-0.0.1-SNAPSHOT.jar
STREAMS_JAR=settlement-streams/build/libs/settlement-streams-0.0.1-SNAPSHOT.jar
KAFKA="docker compose exec -T kafka1 /opt/kafka/bin"

log() { echo "[$(date '+%H:%M:%S')] $*"; }

# 앱을 모두 끈다. Streams는 kill -9로 남은 프로세스가 있을 수 있어 jar 이름으로 찾는다
stop_all() {
  pkill -CONT -f "$STREAMS_JAR" 2>/dev/null || true
  pkill -f "$STREAMS_JAR" 2>/dev/null || true
  pkill -f "$PAYMENT_JAR" 2>/dev/null || true
  pkill -f "$SETTLEMENT_JAR" 2>/dev/null || true
  for _ in $(seq 1 30); do
    pgrep -f "$STREAMS_JAR|$PAYMENT_JAR|$SETTLEMENT_JAR" >/dev/null || return 0
    sleep 1
  done
  pkill -9 -f "$STREAMS_JAR|$PAYMENT_JAR|$SETTLEMENT_JAR" || true
}

# 토픽·Streams 상태·DB를 비운다
reset_all() {
  stop_all
  ./scripts/reset.sh >/dev/null 2>&1
  # reset.sh는 토픽 삭제 직후 다시 만들기 때문에, 내부 토픽 삭제까지 끝났는지 확인한다
  for _ in $(seq 1 30); do
    $KAFKA/kafka-topics.sh --bootstrap-server kafka1:9092 --list | grep -q '^settlement-streams-' || break
    sleep 1
  done
}

wait_http() {
  for _ in $(seq 1 60); do
    curl -s -o /dev/null "$1" && return 0
    sleep 1
  done
  echo "timeout: $1" >&2; return 1
}

# $1 = 로그 디렉터리. PAYMENT_ARGS 환경 변수로 payment-api에 스프링 인자를 넘긴다 (예: --payment.publish-mode=direct)
start_apis() {
  start_payment_api "$1/payment-api.log" >/dev/null
  nohup java -jar "$SETTLEMENT_JAR" > "$1/settlement-api.log" 2>&1 &
  wait_http http://localhost:8080/
  wait_http "http://localhost:8082/reconcile?date=2026-01-01"
}

# $1 = 로그 파일 (이어 쓴다). 시작한 PID를 출력한다
start_payment_api() {
  # shellcheck disable=SC2086
  nohup java -jar "$PAYMENT_JAR" ${PAYMENT_ARGS:-} >> "$1" 2>&1 &
  echo $!
}

# $1 = INSTANCE_ID, $2 = 로그 파일, 나머지 = 스프링 인자 (예: --settlement.grace=PT5M)
# baseline 프로필(at_least_once, grace 0)에서 시작해 실험마다 비교할 값만 덮어쓴다. 시작한 PID를 출력한다
start_streams() {
  local id=$1 file=$2; shift 2
  INSTANCE_ID=$id nohup java -jar "$STREAMS_JAR" --spring.profiles.active=baseline "$@" > "$file" 2>&1 &
  echo $!
}

# $1 = 로그 파일. Streams 상태가 RUNNING이 될 때까지 기다린다
wait_running() {
  for _ in $(seq 1 120); do
    grep -q "State transition from REBALANCING to RUNNING" "$1" && return 0
    sleep 1
  done
  echo "timeout: RUNNING $1" >&2; return 1
}

# $1 = 요청 본문 JSON
generate() {
  curl -s -X POST localhost:8080/payments/generate -H "Content-Type: application/json" -d "$1"
  echo
}

# $1 = KST 날짜(yyyy-MM-dd)
reconcile() {
  curl -s "localhost:8082/reconcile?date=$1"
  echo
}

# $1 = 소비 그룹. 모든 partition의 LAG 합을 출력한다
group_lag() {
  $KAFKA/kafka-consumer-groups.sh --bootstrap-server kafka1:9092 --describe --group "$1" 2>/dev/null \
    | awk '$6 ~ /^[0-9]+$/ {s += $6} END {print s + 0}'
}

# Streams가 payment-events와 repartition 토픽을 끝까지 읽을 때까지 기다린다
wait_streams_caught_up() {
  for _ in $(seq 1 ${1:-300}); do
    [ "$(group_lag settlement-streams)" = 0 ] && return 0
    sleep 1
  done
  echo "timeout: lag" >&2; return 1
}

mysql_q() {
  docker compose exec -T mysql mysql -usettlement -psettlement -N -e "$1" 2>/dev/null
}

# 장애 실험은 재시작 때 changelog로 상태를 복원한다. 윈도우 store changelog는 레코드 시각(결제 발생 시각) 기준으로
# retention.ms(윈도우 크기 + 1일 = 2일)가 지나면 브로커가 지우므로, 며칠 지난 결제 시각을 쓰면 복원할 상태가 없다.
# 그래서 가장 최근 KST 자정 직전을 쓴다. WINDOW_DATE = 그 자정 전날(KST), MIDNIGHT_UTC = 자정의 UTC 표기
WINDOW_DATE=$(TZ=Asia/Seoul date -v-1d +%F)
MIDNIGHT_UTC="$WINDOW_DATE 15:00:00"
TODAY=$(TZ=Asia/Seoul date +%F)

# payment.outbox가 빌 때까지 기다린다
wait_outbox_empty() {
  for _ in $(seq 1 ${1:-900}); do
    [ "$(mysql_q "SELECT COUNT(*) FROM payment.outbox")" = 0 ] && return 0
    sleep 1
  done
  echo "timeout: outbox" >&2; return 1
}

# $1 = 실행 디렉터리. 대사와 원본 합계를 남기고 요약을 출력한다
summarize_reconcile() {
  reconcile "$WINDOW_DATE" > "$1/reconcile.json"
  mysql_q "SELECT COUNT(*), SUM(CASE type WHEN 'APPROVED' THEN amount ELSE -amount END) FROM payment.payment_ledger WHERE occurred_at < '$MIDNIGHT_UTC'" > "$1/truth.txt"
  python3 - "$1" <<'PY' | tee "$1/summary.txt"
import json, sys
from pathlib import Path
out = Path(sys.argv[1])
rec = json.loads((out / "reconcile.json").read_text())
count, amount = (out / "truth.txt").read_text().split()
over = [m for m in rec["mismatches"] if m["diff"] > 0]
under = [m for m in rec["mismatches"] if m["diff"] < 0]
print(f"원본 {rec['date']} {count}건 {int(amount):,}원")
print(f"diffSum {rec['diffSum']:,}원, 불일치 가맹점 {len(rec['mismatches'])}곳 (과다 {len(over)}곳, 과소 {len(under)}곳)")
PY
}
