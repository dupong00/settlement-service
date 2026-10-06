-- 발행한 결제 이벤트의 원본 기록. 정산 대사의 기준
CREATE TABLE payment_ledger (
    event_id    CHAR(36)    NOT NULL PRIMARY KEY,
    payment_id  VARCHAR(64) NOT NULL,
    merchant_id VARCHAR(64) NOT NULL,
    type        VARCHAR(16) NOT NULL,
    amount      BIGINT      NOT NULL,
    occurred_at DATETIME(6) NOT NULL,
    INDEX idx_payment_ledger_occurred_at (occurred_at)
);
