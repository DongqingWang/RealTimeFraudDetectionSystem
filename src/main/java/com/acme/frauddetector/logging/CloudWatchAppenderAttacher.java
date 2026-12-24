package com.acme.frauddetector.logging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

@Component
@ConditionalOnProperty(name = "fraud.logging.cloudwatch.enabled", havingValue = "true")
public class CloudWatchAppenderAttacher {

    private static final Logger log = LoggerFactory.getLogger(CloudWatchAppenderAttacher.class);

    private final CloudWatchLogShipper shipper;
    private Appender<ILoggingEvent> appender;

    public CloudWatchAppenderAttacher(CloudWatchLogShipper shipper) {
        this.shipper = shipper;
    }

    @PostConstruct
    void attach() {
        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        CwAppender cwAppender = new CwAppender(shipper);
        cwAppender.setContext(context);
        cwAppender.start();
        context.getLogger(Logger.ROOT_LOGGER_NAME).addAppender(cwAppender);
        this.appender = cwAppender;
        log.info("cloudwatch log shipper attached to root logger");
    }

    @PreDestroy
    void detach() {
        if (appender != null) {
            LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
            context.getLogger(Logger.ROOT_LOGGER_NAME).detachAppender(appender);
            appender.stop();
            shipper.flush();
        }
    }
}
