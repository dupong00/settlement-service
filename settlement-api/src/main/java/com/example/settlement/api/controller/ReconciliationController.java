package com.example.settlement.api.controller;

import java.time.LocalDate;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.example.settlement.api.dto.ReconciliationResponse;
import com.example.settlement.api.service.ReconciliationService;

import lombok.RequiredArgsConstructor;

@RestController
@RequiredArgsConstructor
public class ReconciliationController {

    private final ReconciliationService reconciliationService;

    @GetMapping("/reconcile")
    public ReconciliationResponse reconcile(@RequestParam LocalDate date) {
        return reconciliationService.reconcile(date);
    }
}
