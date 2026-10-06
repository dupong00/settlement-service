-- 서비스별 데이터베이스. payment는 payment-api, settlement는 settlement-api가 Flyway로 관리한다
CREATE DATABASE IF NOT EXISTS payment;
CREATE DATABASE IF NOT EXISTS settlement;
GRANT ALL PRIVILEGES ON payment.* TO 'settlement'@'%';
GRANT ALL PRIVILEGES ON settlement.* TO 'settlement'@'%';
