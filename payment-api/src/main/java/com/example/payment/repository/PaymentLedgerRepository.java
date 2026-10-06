package com.example.payment.repository;

import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;

import com.example.payment.domain.PaymentLedger;

public interface PaymentLedgerRepository extends JpaRepository<PaymentLedger, UUID> {
}
