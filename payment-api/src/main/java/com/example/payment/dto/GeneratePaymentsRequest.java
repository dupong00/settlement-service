package com.example.payment.dto;

import java.time.OffsetDateTime;

import com.example.payment.service.GeneratePaymentsCommand;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;

/**
 * 결제 이벤트 생성 요청.
 *
 * <p>{@code base}만 필수이고 나머지는 생략하면 기본값을 쓴다.
 *
 * @param count       생성할 결제 건수. 기본 1000
 * @param merchants   가맹점 수. {@code m-0}부터 {@code m-(merchants-1)}까지 만든다. 기본 20
 * @param base        결제 발생 시각의 시작점. 현재보다 과거여야 한다
 * @param spreadSec   {@code base}부터 결제를 흩뿌릴 구간(초). 기본 120
 * @param cancelRatio 승인 뒤 1~30초 안에 취소할 비율. 기본 0.1
 * @param lateRatio   발생 시각은 그대로 두고 발행만 늦출 비율. 기본 0.01
 * @param minDelaySec 늦게 발행할 때 최소 지연(초). 기본 60
 * @param maxDelaySec 늦게 발행할 때 최대 지연(초). 기본 600
 * @param ratePerSec  초당 발행 건수. 0이면 한 번에 발행한다. 기본 0
 */
public record GeneratePaymentsRequest(
        @Positive Integer count,
        @Positive Integer merchants,
        @NotNull OffsetDateTime base,
        @Positive Integer spreadSec,
        @DecimalMin("0.0") @DecimalMax("1.0") Double cancelRatio,
        @DecimalMin("0.0") @DecimalMax("1.0") Double lateRatio,
        @Min(0) Integer minDelaySec,
        @Min(0) Integer maxDelaySec,
        @PositiveOrZero Integer ratePerSec) {

    public GeneratePaymentsRequest {
        count = count == null ? 1000 : count;
        merchants = merchants == null ? 20 : merchants;
        spreadSec = spreadSec == null ? 120 : spreadSec;
        cancelRatio = cancelRatio == null ? 0.1 : cancelRatio;
        lateRatio = lateRatio == null ? 0.01 : lateRatio;
        minDelaySec = minDelaySec == null ? 60 : minDelaySec;
        maxDelaySec = maxDelaySec == null ? 600 : maxDelaySec;
        ratePerSec = ratePerSec == null ? 0 : ratePerSec;
    }

    @AssertTrue(message = "maxDelaySec는 minDelaySec 이상이어야 합니다")
    public boolean isDelayRangeValid() {
        return maxDelaySec >= minDelaySec;
    }

    public GeneratePaymentsCommand toCommand() {
        return new GeneratePaymentsCommand(count, merchants, base, spreadSec, cancelRatio, lateRatio,
                minDelaySec, maxDelaySec, ratePerSec);
    }
}
