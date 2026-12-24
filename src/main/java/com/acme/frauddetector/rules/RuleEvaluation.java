package com.acme.frauddetector.rules;

import java.util.List;

import com.acme.frauddetector.domain.Outcome;
import com.acme.frauddetector.domain.RuleHit;

public record RuleEvaluation(Outcome outcome, int score, List<RuleHit> hits,
                             List<String> executedNodes, List<String> prunedNodes) {
}
