package com.example.settlement.api.domain;

import java.util.UUID;

import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;
import org.springframework.data.domain.Persistable;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

/** consumer group별로 처리를 끝낸 이벤트. 재전달된 이벤트를 PK로 걸러낸다 */
@Entity
@Table(name = "processed_event")
@IdClass(ProcessedEventId.class)
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class ProcessedEvent implements Persistable<ProcessedEventId> {

    @Id
    private String consumerGroup;

    @JdbcTypeCode(SqlTypes.CHAR)
    @Id
    private UUID eventId;

    @Transient
    private boolean isNew = true;

    public static ProcessedEvent of(String consumerGroup, UUID eventId) {
        ProcessedEvent processedEvent = new ProcessedEvent();
        processedEvent.consumerGroup = consumerGroup;
        processedEvent.eventId = eventId;
        return processedEvent;
    }

    @Override
    public ProcessedEventId getId() {
        return new ProcessedEventId(consumerGroup, eventId);
    }

    @Override
    public boolean isNew() {
        return isNew;
    }
}
