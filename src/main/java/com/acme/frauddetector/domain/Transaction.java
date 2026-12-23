package com.acme.frauddetector.domain;

import java.time.Instant;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Transaction(String txnId,
                          String accountId,
                          long amountMinor,
                          String currency,
                          String merchantId,
                          String countryCode,
                          String channel,
                          Instant occurredAt,
                          // tokenized reference only; a raw PAN must never enter this pipeline (PCI DSS)
                          String cardToken) {
}
