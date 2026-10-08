#!/usr/bin/env bash
# 로컬 데이터를 초기화한다. Streams 앱은 모두 종료한 뒤 실행할 것
set -e
cd "$(dirname "$0")/.."
docker compose exec kafka1 /opt/kafka/bin/kafka-streams-application-reset.sh \
  --bootstrap-server kafka1:9092 --application-id settlement-streams --force || true
for t in payment-events settlement-closed late-events; do
  docker compose exec kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic $t --if-exists
done
rm -rf "${TMPDIR:-/tmp}"/settlement-streams
docker compose exec -T mysql mysql -usettlement -psettlement -e "
  TRUNCATE payment.payment_ledger;
  TRUNCATE payment.outbox;
  TRUNCATE settlement.settlement;
  TRUNCATE settlement.settlement_adjustment;
  TRUNCATE settlement.processed_event;"
sleep 3
./scripts/create-topics.sh
