package com.example.settlement.streams;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** 결제 이벤트를 가맹점별 일 정산으로 집계·마감하는 Kafka Streams 서버. 웹과 DB 없이 Kafka에서 읽고 Kafka로 쓴다. */
@SpringBootApplication
public class SettlementStreamsApplication {

    public static void main(String[] args) {
        SpringApplication.run(SettlementStreamsApplication.class, args);
    }
}
