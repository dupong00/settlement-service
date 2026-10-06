package com.example.settlement.api.repository;

public interface ReconciliationRow {

    String getMerchantId();

    long getTruth();

    long getBooked();
}
