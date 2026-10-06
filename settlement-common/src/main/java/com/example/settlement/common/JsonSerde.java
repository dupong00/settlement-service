package com.example.settlement.common;

import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import tools.jackson.databind.json.JsonMapper;

/**
 * 객체와 JSON 바이트를 서로 바꾸는 Kafka Serde.
 *
 * <p>Kafka Streams는 토픽을 읽고 쓸 때마다 Serde가 필요하다. 이벤트 record를 Jackson으로 직렬화한다.
 *
 * @param <T> 직렬화할 타입
 */
public class JsonSerde<T> implements Serde<T> {

    private final JsonMapper json;
    private final Class<T> type;

    /**
     * Serde를 만든다.
     *
     * @param json 스프링이 등록한 JsonMapper. 날짜 형식 등 설정을 서버와 맞추려고 주입받는다
     * @param type 역직렬화할 클래스
     */
    public JsonSerde(JsonMapper json, Class<T> type) {
        this.json = json;
        this.type = type;
    }

    @Override
    public Serializer<T> serializer() {
        // tombstone(값이 null인 레코드)은 그대로 null로 보낸다
        return (topic, data) -> data == null ? null : json.writeValueAsBytes(data);
    }

    @Override
    public Deserializer<T> deserializer() {
        return (topic, bytes) -> bytes == null ? null : json.readValue(bytes, type);
    }
}
