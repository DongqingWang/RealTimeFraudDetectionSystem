package com.acme.frauddetector.rules.engine;

public class InvalidRuleConfigException extends RuntimeException {

    public InvalidRuleConfigException(String message) {
        super(message);
    }
}
