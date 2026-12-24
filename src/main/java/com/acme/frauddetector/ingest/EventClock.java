package com.acme.frauddetector.ingest;

import java.time.Instant;

import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;

/**
 * Single in-process watermark (valid while listener concurrency = 1; per-partition
 * watermarks are the follow-up if concurrency rises). Late events never move the
 * watermark backwards and never mutate earlier decisions — they become corrections.
 */
@Component
public class EventClock {

    private final long latenessMs;
    private volatile long watermarkMs = Long.MIN_VALUE;

    public EventClock(FraudProperties props) {
        this.latenessMs = props.rules().latenessMs();
    }

    public boolean isLate(Instant occurredAt) {
        long eventMs = occurredAt.toEpochMilli();
        return watermarkMs != Long.MIN_VALUE && eventMs < watermarkMs;
    }

    public void advance(Instant occurredAt) {
        long candidate = occurredAt.toEpochMilli() - latenessMs;
        if (candidate > watermarkMs) {
            watermarkMs = candidate;
        }
    }
}
