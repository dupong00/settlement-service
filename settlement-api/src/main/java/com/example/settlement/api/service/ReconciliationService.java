package com.example.settlement.api.service;

import java.time.LocalDate;
import java.util.List;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.example.settlement.api.dto.ReconciliationResponse;
import com.example.settlement.api.dto.ReconciliationResponse.Mismatch;
import com.example.settlement.api.repository.ReconciliationRow;
import com.example.settlement.api.repository.SettlementRepository;

import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class ReconciliationService {

    private final SettlementRepository settlementRepository;

    @Transactional(readOnly = true)
    public ReconciliationResponse reconcile(LocalDate date) {
        List<ReconciliationRow> rows = settlementRepository.reconcile(date);
        List<Mismatch> mismatches = rows.stream()
                .filter(row -> row.getBooked() != row.getTruth())
                .map(row -> new Mismatch(row.getMerchantId(), row.getTruth(), row.getBooked(),
                        row.getBooked() - row.getTruth()))
                .toList();
        long diffSum = mismatches.stream().mapToLong(Mismatch::diff).sum();
        return new ReconciliationResponse(date, rows.size(), diffSum, mismatches);
    }
}
