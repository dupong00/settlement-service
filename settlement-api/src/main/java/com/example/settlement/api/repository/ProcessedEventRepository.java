package com.example.settlement.api.repository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.example.settlement.api.domain.ProcessedEvent;
import com.example.settlement.api.domain.ProcessedEventId;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, ProcessedEventId> {
}
