# settlement-service

결제 승인·취소 이벤트를 Kafka Streams로 집계해 가맹점별 일 정산 금액을 마감하는 서비스.

## 구조

```
payment-api ──▶ payment-events ──▶ settlement-streams
                                     selectKey(merchantId) → 1일 윈도우 → suppress
                                              │
                                              ▼
                                     settlement-closed ──▶ settlement-api ──▶ settlement
                                     late-events       ──▶ settlement-api ──▶ settlement_adjustment

settlement-api /reconcile: payment.payment_ledger vs settlement + settlement_adjustment 대사
```

| 모듈 | 역할 | 의존 | 포트 |
|---|---|---|---|
| `settlement-common` | 이벤트(`PaymentEvent`, `SettlementClosed`), 토픽 이름, JSON Serde | kafka-clients, Jackson | - |
| `payment-api` | 결제 이벤트 발행, 원본 결제 기록 (`POST /payments/generate`) | Web, Kafka, JPA | 8080 |
| `settlement-streams` | 가맹점별 일 정산 집계·마감 | Kafka Streams (웹·DB 없음) | - |
| `settlement-api` | 정산·보정 적재, 대사 (`GET /reconcile?date=`) | Web, Kafka, JPA | 8082 |

패키지 구성 (payment-api, settlement-api 공통)

```
controller  REST API
service     트랜잭션 경계, 비즈니스 로직
domain      JPA 엔티티 (Lombok)
repository  Spring Data JPA
consumer    @KafkaListener (settlement-api)
kafka       KafkaTemplate 발행 (payment-api)
```

테이블은 Flyway로 만들고 JPA는 `ddl-auto: validate`로 엔티티와 스키마가 맞는지만 검사한다.

DB는 MySQL 하나에 데이터베이스를 나눈다. `payment`는 payment-api, `settlement`는 settlement-api가 Flyway로 관리한다.
시각은 UTC로 저장하고(`hibernate.jdbc.time_zone: UTC`), 정산 일자는 KST로 바꿔 계산한다.
대사는 실제 PG 거래 내역 대신 `payment.payment_ledger`를 원본으로 읽는다.

## 설정 기본값과 실험 출발점

`settlement-streams`의 `application.yml`은 실험으로 정한 최종 설정이다. 처리 보장은 `exactly_once_v2`다. grace 5분은 마감 기준이 없어 둔 값이다.
실험 스크립트는 `baseline` 프로필(`at_least_once`, grace 0)로 Streams를 띄우고 비교할 값만 인자로 덮어쓴다. 실험 근거는 `docs/evidence/RESULTS.md`.

## 실행

```bash
docker compose up -d
./scripts/create-topics.sh
./gradlew build -x test

java -jar payment-api/build/libs/payment-api-0.0.1-SNAPSHOT.jar
java -jar settlement-api/build/libs/settlement-api-0.0.1-SNAPSHOT.jar
java -jar settlement-streams/build/libs/settlement-streams-0.0.1-SNAPSHOT.jar
INSTANCE_ID=1 java -jar settlement-streams/build/libs/settlement-streams-0.0.1-SNAPSHOT.jar   # 두 번째 인스턴스

curl -X POST localhost:8080/payments/generate -H "Content-Type: application/json" \
  -d '{"count": 500, "base": "2026-10-01T23:58:00+09:00", "lateRatio": 0.01}'
curl "localhost:8082/reconcile?date=2026-10-01"
```

- Kafka UI: http://localhost:8090
- 데이터 초기화: 앱을 모두 끈 뒤 `./scripts/reset.sh`
- 결제 발생 시각(`base`)은 현재 시각보다 과거로 준다. Kafka 4.x 브로커는 1시간 넘게 미래인 레코드를 거부하고(`log.message.timestamp.after.max.ms`), Streams가 repartition 토픽에 쓰다 거부당하면 ERROR 상태로 멈춘다
- 브로커 포트(19092/29092/39092)가 kafka-chat-ordering과 같으므로 동시에 띄우지 않는다

`POST /payments/generate` 요청 본문 (`base`만 필수)

| 필드 | 기본값 | 설명 |
|---|---|---|
| `count` | 1000 | 결제 건수 |
| `merchants` | 20 | 가맹점 수 (`m-0` ~ `m-(n-1)`) |
| `base` | - | 결제 발생 시각 시작점. 현재보다 과거 |
| `spreadSec` | 120 | `base`부터 결제를 흩뿌릴 구간(초) |
| `cancelRatio` | 0.1 | 취소 비율 |
| `lateRatio` | 0.01 | 발행을 늦출 비율 |
| `minDelaySec` / `maxDelaySec` | 60 / 600 | 늦은 발행 지연 구간(초) |
| `ratePerSec` | 0 | 초당 발행 건수. 0이면 한 번에 발행 |

요청 예시는 `http/*.http` (IntelliJ HTTP Client에서 바로 실행)

## 실험으로 확인한 것과 다루지 않은 것

이 실습은 모여타에서 기사 정산을 맡기 전에 정산 흐름과 Kafka를 익히려고 했다. 모여타 정산이 외부 지급대행 API 연동으로 바뀌면서 아래 범위에서 마무리했다. 실험 근거는 `docs/evidence/RESULTS.md`.

### 확인한 것

- 기본 1일 윈도우는 UTC 기준이라 KST 09:00에 경계가 생긴다. `KstDailyWindows`로 KST 자정에 맞췄다 (실험 1)
- grace 0·1·5·10분의 보정 건수와 마감 지연을 비교해 5분을 정했다 (실험 2)
- grace 이후 도착한 결제는 `LateEventClassifier`로 `late-events`에 분리해 보정으로 넘겼다
- suppress 버퍼에 상한을 두고 넘치면 멈추게 했다 (`maxBytes(...).shutDownWhenFull()`)
- 재시작 때 중복 집계가 생기는 것을 확인하고 `exactly_once_v2`로 막았다 (실험 3)
- Outbox 재발행 중복은 Streams 밖에서 들어오므로 집계 전에 eventId로 걸렀다 (실험 4)

### 다루지 않은 것

- **이벤트가 끊긴 partition의 마감:** 윈도우 마감은 stream time이 흘러야 일어난다. 결제가 끊긴 partition은 마감이 늦어진다. 운영이라면 tick 이벤트 같은 장치가 필요하다. 실습 데이터는 계속 흐르게 만들어 재현하지 않았다.
- **실제 지연 분포로 grace 다시 정하기:** 실제 PG의 도착 지연 데이터가 없어 5분은 실험 비교로 정한 값이다. 운영이라면 도착 지연 p99와 마감 시각으로 다시 정한다.
- **자정 직전 인스턴스 장애의 복구 시간:** `num.standby.replicas`로 state store 복구를 줄일 수 있는지는 측정하지 않았다.
- **DB 직접 집계와 비교:** settlement-api가 payment-events를 바로 읽어 UPDATE로 합산하는 방식과 DB 쓰기 횟수와 처리 시간을 비교하지 않았다.

## 작업 기간과 기록

- 작업: 2026.10.06 - 10.13 (로컬)
- 저장소 공개: 2026.12.05
- 로컬에서 커밋 없이 작업한 뒤 공개하면서 파일의 마지막 수정 날짜를 기준으로 날짜별 커밋을 나눴다. 한 파일이 여러 날 수정됐다면 마지막으로 수정한 날의 커밋에 들어 있다.
