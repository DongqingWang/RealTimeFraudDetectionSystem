package com.acme.frauddetector.domain;

public record RuleHit(String ruleId, String ruleVersion, int score, String evidence, boolean shadow) {
}
