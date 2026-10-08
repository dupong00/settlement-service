-- 발행할 결제 이벤트. 원장과 같은 트랜잭션에 쓰고, OutboxRelay가 Kafka로 보낸 뒤 지운다
-- 이벤트 내용은 원장(payment_ledger)과 join해 읽으므로 따로 담지 않는다
CREATE TABLE outbox (
    id           BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    event_id     CHAR(36)    NOT NULL,
    -- 이 시각부터 발행한다. 늦은 발행·발행 속도 조절 실험을 메모리 스케줄러 대신 데이터로 표현한다
    available_at DATETIME(6) NOT NULL,
    INDEX idx_outbox_available_at (available_at, id)
);
