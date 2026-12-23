package com.acme.frauddetector.rules;

import java.util.Optional;

import com.acme.frauddetector.domain.RuleHit;
import com.acme.frauddetector.domain.Transaction;

public interface Rule {

    String id();

    String version();

    Optional<RuleHit> evaluate(Transaction txn);
}
