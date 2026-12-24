package com.acme.frauddetector.logging;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.UnsynchronizedAppenderBase;

/**
 * Bridges logback into the CloudWatch shipper. Attached programmatically at startup
 * (no logback-spring.xml needed, so Boot's default console logging stays untouched).
 */
public class CwAppender extends UnsynchronizedAppenderBase<ILoggingEvent> {

    private final CloudWatchLogShipper shipper;

    public CwAppender(CloudWatchLogShipper shipper) {
        this.shipper = shipper;
    }

    @Override
    protected void append(ILoggingEvent event) {
        // never feed the shipper's own logs back into the shipper
        if (event.getLoggerName().startsWith("com.acme.frauddetector.logging")) {
            return;
        }
        shipper.offer("%s %s %s".formatted(event.getLevel(), event.getLoggerName(), event.getFormattedMessage()));
    }
}
