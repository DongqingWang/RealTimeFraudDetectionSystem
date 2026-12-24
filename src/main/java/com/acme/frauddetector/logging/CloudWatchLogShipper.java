package com.acme.frauddetector.logging;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import software.amazon.awssdk.services.cloudwatchlogs.CloudWatchLogsClient;
import software.amazon.awssdk.services.cloudwatchlogs.model.ResourceAlreadyExistsException;
import software.amazon.awssdk.services.cloudwatchlogs.model.CreateLogGroupRequest;
import software.amazon.awssdk.services.cloudwatchlogs.model.CreateLogStreamRequest;
import software.amazon.awssdk.services.cloudwatchlogs.model.InputLogEvent;
import software.amazon.awssdk.services.cloudwatchlogs.model.PutLogEventsRequest;

/**
 * Ships application logs to CloudWatch Logs (LocalStack locally) in batches.
 * Chosen over a DaemonSet agent after the fluent-bit route proved brittle in kind
 * (plugin endpoint/use_tls quirks, sparse /var/log/containers symlinks); see OCB-4-4
 * findings. Shipper failures never propagate into the logging path: they are counted
 * and the buffer drops oldest lines when full.
 */
@Component
@ConditionalOnProperty(name = "fraud.logging.cloudwatch.enabled", havingValue = "true")
public class CloudWatchLogShipper {

    private static final Logger log = LoggerFactory.getLogger(CloudWatchLogShipper.class);
    private static final int BUFFER_CAP = 10_000;
    private static final int BATCH = 500;

    private final CloudWatchLogsClient client;
    private final FraudProperties props;
    private final Counter shipped;
    private final Counter failures;
    private final Counter dropped;
    private final ConcurrentLinkedQueue<String> buffer = new ConcurrentLinkedQueue<>();
    private final AtomicLong droppedCount = new AtomicLong();
    private final String streamName;
    private boolean streamReady;

    public CloudWatchLogShipper(CloudWatchLogsClient client, FraudProperties props, MeterRegistry metrics) {
        this.client = client;
        this.props = props;
        this.shipped = Counter.builder("fraud_cw_logs_shipped_total").register(metrics);
        this.failures = Counter.builder("fraud_cw_ship_failures_total").register(metrics);
        this.dropped = Counter.builder("fraud_cw_logs_dropped_total").register(metrics);
        String host;
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            host = "unknown";
        }
        this.streamName = host;
    }

    public void offer(String line) {
        while (buffer.size() >= BUFFER_CAP) {
            buffer.poll();
            droppedCount.incrementAndGet();
            dropped.increment();
        }
        buffer.offer(line);
    }

    @Scheduled(fixedDelayString = "${fraud.logging.cloudwatch.flush-ms:5000}")
    public void flush() {
        List<InputLogEvent> events = new ArrayList<>(BATCH);
        String line;
        while (events.size() < BATCH && (line = buffer.poll()) != null) {
            events.add(InputLogEvent.builder().timestamp(System.currentTimeMillis()).message(line).build());
        }
        if (events.isEmpty()) {
            return;
        }
        try {
            ensureStream();
            client.putLogEvents(PutLogEventsRequest.builder()
                    .logGroupName(props.logging().cloudwatch().group())
                    .logStreamName(streamName)
                    .logEvents(events)
                    .build());
            shipped.increment(events.size());
        } catch (RuntimeException e) {
            failures.increment();
            log.warn("cloudwatch ship failed ({} events dropped from this batch): {}", events.size(), e.toString());
        }
    }

    private void ensureStream() {
        if (streamReady) {
            return;
        }
        String group = props.logging().cloudwatch().group();
        try {
            client.createLogGroup(CreateLogGroupRequest.builder().logGroupName(group).build());
        } catch (ResourceAlreadyExistsException ignored) {
            // idempotent provisioning
        }
        try {
            client.createLogStream(CreateLogStreamRequest.builder()
                    .logGroupName(group).logStreamName(streamName).build());
        } catch (ResourceAlreadyExistsException ignored) {
            // idempotent provisioning
        }
        streamReady = true;
    }
}
