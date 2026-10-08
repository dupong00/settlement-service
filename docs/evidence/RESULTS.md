# 실험 결과

판단 기준은 대사 차액이다. `GET /reconcile?date=`는 원장(`payment.payment_ledger`)과 정산 + 보정 합계를 가맹점별로 비교하고, 차액 합(`diffSum`)이 0원이면 맞다.

실행 환경: MacBook 한 대, Docker로 Kafka 4.1 브로커 3대(KRaft)와 MySQL 8.4, Kafka Streams 4.2.1, Spring Boot 4.1, Java 25.
실행별 로그와 원본 숫자는 같은 폴더 아래 실험별 디렉터리에 있다. 재현 스크립트는 `scripts/experiment/`.

## 실험 1. 일 윈도우 경계 (UTC vs KST)

`scripts/experiment/exp1-window-boundary.sh UTC|KST`, `http/experiment-1-window-boundary.http`와 같은 묶음.
결제 4묶음(10/1 23시, 10/2 03시, 10/2 09시, 10/3 00시)을 취소·지연 없이 보낸다.

| 경계 | 10/1 정산 | 10/1 대사 차액 | 10/2 대사 차액 |
|---|---|---|---|
| UTC (Kafka 기본 `TimeWindows`) | 29,138,300원 = 10/1 23시 14,549,600 + **10/2 03시 14,588,700** | +14,588,700 | -24,637,800 (10/2 윈도우 미마감) |
| KST (`KstDailyWindows`) | 15,223,400원 = 10/1 23시만 | 0 | 0 |

- 기본 1일 윈도우는 epoch 기준이라 경계가 UTC 자정, 즉 KST 09:00이다. KST 새벽 결제가 전날 정산에 들어갔다.
- 10/3 윈도우는 뒤따르는 결제가 없어 두 경우 모두 닫히지 않는다(stream time이 넘어가지 않음).

## 실험 2. grace 비교

`scripts/experiment/exp2-grace.sh <분>`. 10/1 23:50~10/2 00:13 결제 약 6만 건을 초당 44건으로 발행해 결제 시각과 발행 시각이 1:1로 흐르게 하고,
1%만 1~10분 늦게 발행했다. 그러면 발행 지연이 그대로 event time 기준 지연이 된다.

| grace | 늦게 발행한 이벤트(전체) | late-events (10/1 윈도우) | 확정 지연 | suppress 버퍼 최대 | dropped-records | 10/1 대사 차액 |
|---|---|---|---|---|---|---|
| 0 | 654 | 165 | 2초 | 673 B | 0 | 0 |
| 1분 | 599 | 127 | 65초 | 1,168 B | 0 | 0 |
| 5분 | 613 | 55 | 308초 | 1,168 B | 0 | 0 |
| 10분 | 620 | 0 | 605초 | 1,168 B | 0 | 0 |

- 확정 지연 = stream time이 자정을 처음 지난 벽시계 시각부터 10/1 마감 발행까지. 늦게 발행한 이벤트 중 자정 전 결제만 10/1 윈도우를 놓칠 수 있다.
- **확정 지연은 grace + 최대 `commit.interval.ms`다.** 집계 결과는 레코드 캐시에 있다가 커밋 때 suppress로 내려간다. at_least_once 기본 커밋 간격 30초만큼 더 늦어질 수 있다(측정 2~8초, 점검 실행에서 28초).
  그래서 마감을 자정 뒤 10분으로 정하면 grace 10분은 605초로 마감을 넘긴다.
- **suppress 버퍼는 이벤트가 아니라 가맹점 × 열린 윈도우 수만큼 쌓인다.** 가맹점 20곳에서 1KB 남짓이고 grace를 바꿔도 거의 같다.
- late-events 건수와 보정(`settlement_adjustment`) 건수가 매번 같았고, 집계 프로세서의 `dropped-records-total`은 0이었다. 집계가 버릴 이벤트를 하나도 빠짐없이 골라냈다.
- grace 10분에서 late-events 0건은 주입한 지연이 최대 10분이라서다. 실제 지연 분포에서는 다를 수 있다.

무효 처리: 처음 돌린 grace 0·10분은 실행 중 노트북이 잠자기에 들어가 발행 속도와 stream time이 어긋났다. `exp2-grace/invalid-sleep/`에 두고 `caffeinate`로 다시 돌렸다.

## 실험 3. 장애와 처리 보장 (at_least_once vs exactly_once_v2)

가장 최근 KST 자정 기준 23:57~00:02 결제 약 6만 건을 초당 198건으로 5분 동안 발행한다. 늦은 발행은 끈다.

### 3-1. 자정 직전 kill -9 후 재시작

`scripts/experiment/exp3-kill.sh <guarantee> <회차>`. 발행 시작 110~140초 뒤(stream time 23:59 무렵) Streams를 kill -9로 죽이고 10초 뒤 다시 띄운다.

| 회차 | at_least_once 대사 차액 | exactly_once_v2 대사 차액 |
|---|---|---|
| 1 | +22,556,700원 | 0 |
| 2 | +55,579,700원 | 0 |
| 3 | +214,679,400원 | 0 |

- at_least_once는 마지막 커밋 뒤 처리한 레코드의 상태 변경이 changelog에 남은 채, 같은 레코드를 커밋된 offset부터 다시 처리해 두 번 더한다. 금액 차이는 죽은 시점이 마지막 커밋에서 얼마나 지났는지(최대 30초)에 달렸다.
- exactly_once_v2는 상태 변경, 출력, offset 커밋이 한 트랜잭션이라 죽으면 함께 버려진다.

### 3-2. 세션 시간보다 오래 멈춤 (좀비)

`scripts/experiment/exp3-freeze.sh <guarantee> <회차>`. 인스턴스 2대, `session.timeout.ms=10000`. 한 대를 kill -STOP으로 25초 멈춰 다른 인스턴스가 partition을 가져가게 한 뒤 kill -CONT로 깨운다.

| 회차 | at_least_once 대사 차액 | exactly_once_v2 대사 차액 | exactly_once_v2에서 깨어난 인스턴스가 받은 거절 |
|---|---|---|---|
| 1 | +116,424,600원 | 0 | `CommitFailedException: Transaction offset Commit failed due to consumer group metadata mismatch` |
| 2 | +68,057,100원 | 0 | 같음 |
| 3 | +48,394,500원 | 0 | `ProducerFencedException: There is a newer producer with the same transactionalId` |

- exactly_once_v2에서 좀비의 쓰기는 대부분 offset을 트랜잭션에 넣는 단계에서 consumer group 세대 불일치로 거절되고, 트랜잭션이 abort됐다(`Aborting incomplete transaction`).
  EOS v1처럼 새 주인이 같은 transactional.id로 producer epoch를 올려 막는 구조가 아니다. v2는 thread마다 transactional.id가 따로다.
- at_least_once에서는 깨어난 인스턴스가 `CommitFailedException`, `TaskMigratedException`을 받고 다시 참여하지만, 그 전에 쓴 결과와 새 주인이 다시 처리한 결과가 함께 반영돼 과다 집계됐다.

### 3-3. 처리량

`scripts/experiment/exp3-throughput.sh <guarantee> <회차>`. Streams를 끈 채 결제 50만 건(이벤트 약 55만 건, 가맹점 200곳)을 쌓고, Streams를 띄워 thread `process-total`이 이벤트 수 × 2(payment-events + repartition)에 이를 때까지 0.1초 간격 로그로 잰다.

| 회차 | at_least_once | exactly_once_v2 |
|---|---|---|
| 1 | 175,190 건/초 (3.14초) | 107,471 건/초 (5.12초) |
| 2 | 179,750 건/초 (3.06초) | 71,905 건/초 (7.65초) |
| 3 | 177,982 건/초 (3.09초) | 99,818 건/초 (5.51초) |
| 중앙값 | 177,982 | 99,818 (**44% 감소**) |

- consumer lag로 재면 at_least_once는 30초 커밋 주기만큼 늦게 0이 돼 비교가 기운다. 그래서 처리 레코드 수로 쟀다.
- 기본값 그대로 비교했다. exactly_once_v2는 `commit.interval.ms` 기본값이 100ms(at_least_once는 30초)라 트랜잭션 비용과 잦은 커밋이 함께 반영돼 있다. exactly_once_v2 편차가 크다.
- 측정 시간이 3~8초로 짧다. 로컬 한 대에서 브로커 3대를 함께 돌린 결과다.

### 실험 중 부딪힌 문제: 윈도우 changelog 보존 기간

3-1 첫 실행은 과다가 아니라 **945,651,900원 과소 집계**였다(`exp3-kill/invalid-old-event-time/`).

- 윈도우 store changelog는 `cleanup.policy=compact,delete`, `retention.ms` = 윈도우 크기 + `windowstore.changelog.additional.retention.ms`(기본 1일) = 2일이다.
- 브로커는 레코드 시각으로 보존 기간을 판단하는데, changelog 레코드 시각은 결제 발생 시각이다. 일주일 전(10/1) 날짜로 만든 테스트 데이터라 브로커가 이미 지웠고(earliest offset = latest offset), 재시작 때 복원할 상태가 없었다.
- 실제 운영에서는 결제 시각이 현재와 가까워 문제가 안 되지만, **보존 기간보다 오래된 결제를 다시 처리(재정산)할 때는 `windowstore.changelog.additional.retention.ms`를 그만큼 늘려야 한다.**
- 이후 장애 실험은 가장 최근 KST 자정 직전 시각을 쓴다(`lib.sh`의 `WINDOW_DATE`).

## 실험 4. 발행 유실과 중복 (직접 발행 vs outbox)

payment-api 발행 방식을 `payment.publish-mode`로 고른다.
- `direct`(이전 방식): 원장 저장 뒤 메모리 스케줄러가 바로 보낸다
- `outbox`: 원장과 outbox 행을 한 트랜잭션에 쓰고 폴링 릴레이(0.1초, 500건씩)가 보낸 뒤 Broker 응답을 받은 행만 지운다

Streams 입구에는 eventId 중복 제거(`settlement.dedupe.enabled`)를 둔다. 결제 조건은 실험 3과 같다(23:57~00:02, 초당 198건).

| 실험 | 스크립트 | 이전 | 바꾼 뒤 |
|---|---|---|---|
| 4-1. 발행 도중 payment-api kill -9 후 재시작 | `exp4-publisher-kill.sh` | direct: 원장 59,709건 중 payment-events 24,391건, 대사 -455,344,600원 | outbox: kill 때 outbox에 34,216건 남음. 재시작 후 모두 발행, 원장 59,684건 = payment-events 59,684건, 대사 0 |
| 4-2. 발행 응답 뒤 outbox 행 삭제 전 kill -9 | `exp4-relay-duplicate.sh` | 중복 제거 끔: 대사 +20,823,900원 | 중복 제거 켬: 중복 500건 걸러냄, 대사 0 |
| 4-3. 발행 중 브로커 3대 150초 정지 | `exp4-broker-outage.sh` | direct: `Expiring N record(s) ... 120002 ms has passed since batch creation`로 110건 버려짐, 대사 -1,088,000원 | outbox: 정지 중 45,356건이 outbox에 대기, 재개 후 발행, 대사 0 |

- 4-1 direct는 자정 뒤 결제까지 사라져 stream time이 자정을 못 넘으면 윈도우가 닫히지 않는다. 두 방식 모두 재시작 뒤 자정 뒤 결제 200건을 더 보내 닫았다.
- 4-2는 `payment.outbox.pause-before-delete=3s`로 발행 뒤 삭제 전에 멈추게 해, 그 사이 죽이면 마지막 batch(500건)가 반드시 다시 나가게 했다.
  exactly_once_v2는 Streams가 읽고 쓰는 구간만 보장하므로 입력 토픽에 들어온 중복은 그대로 더한다. 그래서 중복 제거는 처리 보장과 별개로 필요하다.
- 4-3 direct는 Producer가 버퍼의 레코드를 `delivery.timeout.ms`(기본 120초)까지 재시도하다 버렸다. 정지 중 보낸 결제 생성 요청(100건)은 두 방식 모두 성공했다.
- 1회씩 돌렸다. 4-1 outbox는 닫는 결제를 넣기 전 첫 실행도 대사 0이었다.

## 실험 5. 확정 합계를 내보내는 방식과 커밋 간격

`scripts/experiment/exp5-emit.sh <이름> [인자]`. grace 5분 고정, 늦은 발행 없음. 23:57~00:07 결제 약 2.6만 건을 초당 44건(결제 시각과 1:1)으로 발행한다.
마감 지연 = stream time이 자정 + grace를 처음 넘은 벽시계 시각부터 마감 발행까지. changelog는 read_committed로 읽은 실제 레코드 수(트랜잭션 마커 제외).

| 변형 | 처리 보장 | 내보내는 방식 | commit.interval.ms | 마감 지연 | 집계 changelog | suppress changelog | 대사 |
|---|---|---|---|---|---|---|---|
| A | at_least_once | suppress | 30초 (기본) | 4.1초 | 420 | 440 | 0 |
| B | at_least_once | suppress | 1초 | 1.0초 | 10,184 | 10,204 | 0 |
| C | at_least_once | onWindowClose | 30초 | 시작 실패 | - | - | - |
| D | exactly_once_v2 | suppress | 100ms (기본) | 0.4초 | 21,734 | 21,754 | 0 |
| E | exactly_once_v2 | onWindowClose | 100ms | 시작 실패 | - | - | - |

- 집계 결과는 레코드 캐시에 모였다가 커밋 때 changelog와 suppress로 내려간다. 같은 가맹점의 갱신을 캐시가 마지막 값 하나로 줄이므로, 커밋 간격을 줄이면 마감은 빨라지고 changelog 쓰기는 늘어난다(30초 → 1초: 지연 4.1 → 1.0초, 집계 changelog 24배).
- exactly_once_v2는 기본 커밋 간격이 100ms라 마감 지연이 0.4초로 거의 없지만 changelog 쓰기가 at_least_once 기본의 약 52배다. 실험 3-3의 처리량 44% 감소에는 이 쓰기 비용도 들어 있다.
- A의 4.1초는 윈도우가 닫힌 순간이 커밋 주기 중 어디였는지에 따라 0~30초 사이에서 정해진다(실험 2에서 2~8초, 점검 실행에서 28초).
- C, E: `ON_WINDOW_CLOSE strategy is only supported for TimeWindows and SlidingWindows`. `EmitStrategy.onWindowClose()`(KIP-825)는 `KStreamWindowAggregate`가 기본 `TimeWindows`, `SlidingWindows`만 받는다. KST 자정 커스텀 윈도우를 유지하려면 suppress를 써야 한다.
  결제 시각을 15시간 당겨 UTC 경계에 맞추는 우회는 레코드 시각이 실제 결제 시각과 달라져(changelog 보존, 늦은 결제 판정, 결과 시각 변환) 택하지 않았다.
- 중복 제거 store changelog는 이벤트마다 1건(약 2.6만 건)이라 변형과 무관하게 가장 크다.

## 바꾼 코드

- `LateEventClassifier`: 윈도우 집계 바로 앞에서 grace를 넘긴 이벤트를 골라 late-events로 보낸다. 집계 프로세서(`KStreamWindowAggregate`)는 task stream time이 아니라 자기가 본 레코드 시각 최댓값(`observedStreamTime`, 재시작 때 비어서 시작)으로 판정하므로 같은 방식으로 판정한다.
- suppress 버퍼 `unbounded()` → `maxBytes(10MB).shutDownWhenFull()`. `untilWindowCloses`는 strict 버퍼만 받아 버퍼가 차도 미확정 합계를 먼저 내보낼 수 없다. unbounded는 힙이 차면 OOM으로 죽는다.
- 내부 토픽 `topic.min.insync.replicas=2` 명시(브로커 기본값도 2).
- `metrics.recording.level=DEBUG`와 `StreamsMetricsLogger`: suppress 버퍼, dropped-records, process-total을 로그로 남긴다.
- payment-api outbox: `outbox` 테이블(V2), 결제 1,000건 단위로 원장과 함께 커밋, `OutboxRelay`(폴링, Broker 응답 뒤 삭제). 이전 방식은 `payment.publish-mode=direct`로 남겼다.
- `EventIdDeduplicator`: payment-events 입구에서 eventId 중복을 윈도우 store(결제 시각 기준, 보관 1일)로 거른다.
- `settlement.emit-mode`: suppress와 `EmitStrategy.onWindowClose()` 선택. KST 경계에서는 suppress만 동작한다.
