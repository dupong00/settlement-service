package com.example.payment.controller;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.example.payment.dto.GeneratePaymentsRequest;
import com.example.payment.dto.GeneratePaymentsResponse;
import com.example.payment.service.PaymentGenerateService;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;

/** 결제 이벤트 생성 API. */
@RestController
@RequestMapping("/payments")
@RequiredArgsConstructor
public class PaymentController {

    private final PaymentGenerateService paymentGenerateService;

    /**
     * 결제 이벤트를 생성해 발행한다.
     *
     * @param request 생성 조건
     * @return 생성·지연 건수
     */
    @PostMapping("/generate")
    public GeneratePaymentsResponse generate(@Valid @RequestBody GeneratePaymentsRequest request) {
        return GeneratePaymentsResponse.from(paymentGenerateService.generate(request.toCommand()));
    }
}
