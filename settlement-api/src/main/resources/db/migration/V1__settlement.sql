-- Streams가 마감한 가맹점별 일 정산
CREATE TABLE settlement (
    merchant_id     VARCHAR(64) NOT NULL,
    settlement_date DATE        NOT NULL,
    window_start    DATETIME(6) NOT NULL,
    amount          BIGINT      NOT NULL,
    closed_at       DATETIME(6) NOT NULL,
    PRIMARY KEY (merchant_id, settlement_date)
);

-- grace 이후 도착해 다음 정산에 반영할 보정
CREATE TABLE settlement_adjustment (
    id            BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    event_id      CHAR(36)    NOT NULL,
    merchant_id   VARCHAR(64) NOT NULL,
    original_date DATE        NOT NULL,
    applied_date  DATE        NOT NULL,
    amount        BIGINT      NOT NULL,
    created_at    DATETIME(6) NOT NULL
);

CREATE TABLE processed_event (
    consumer_group VARCHAR(64) NOT NULL,
    event_id       CHAR(36)    NOT NULL,
    PRIMARY KEY (consumer_group, event_id)
);
