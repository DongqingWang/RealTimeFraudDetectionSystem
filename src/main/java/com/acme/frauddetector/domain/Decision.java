package com.acme.frauddetector.domain;

import java.time.Instant;
import java.util.List;

public record Decision(String decisionId,
                       String txnId,
                       String accountId,
                       Outcome outcome,
                       int score,
                       List<RuleHit> matchedRules,
                       String ruleSetVersion,
                       long latencyMs,
                       long e2eLatencyMs,
                       String latencySource,
                       boolean correction,
                       String correctionOf,
                       Instant decidedAt) {
}
