#!/usr/bin/env bash
# payment-events 키는 paymentId. 보정·재처리를 위해 7일 보관한다
# settlement-closed는 마감된 가맹점별 일 정산, late-events는 grace 이후 도착한 이벤트
K="docker compose exec kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092"
$K --create --if-not-exists --topic payment-events --partitions 6 --replication-factor 3 \
  --config min.insync.replicas=2 --config retention.ms=604800000
$K --create --if-not-exists --topic settlement-closed --partitions 6 --replication-factor 3 --config min.insync.replicas=2
$K --create --if-not-exists --topic late-events --partitions 6 --replication-factor 3 --config min.insync.replicas=2
$K --describe --topic payment-events
