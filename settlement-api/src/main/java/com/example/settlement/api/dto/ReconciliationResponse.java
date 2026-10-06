package com.example.settlement.api.dto;

import java.time.LocalDate;
import java.util.List;

/** mismatches가 비어 있으면 원본 결제와 정산 + 보정의 합이 가맹점별로 모두 일치한다 */
public record ReconciliationResponse(LocalDate date, int merchants, long diffSum, List<Mismatch> mismatches) {

    public record Mismatch(String merchantId, long truth, long booked, long diff) {
    }
}
