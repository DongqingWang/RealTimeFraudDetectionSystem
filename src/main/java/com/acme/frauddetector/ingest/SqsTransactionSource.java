package com.acme.frauddetector.ingest;

import java.net.URI;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;
import com.acme.frauddetector.domain.Transaction;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import tools.jackson.databind.ObjectMapper;

/**
 * Managed-queue ingest path (the assignment names SQS/PubSub/Ali MS). SQS offers no
 * replay and no partition ordering, so this transport is a compliance/demo surface:
 * stateless rules are transport-independent, and dedup makes dual-source delivery safe.
 * Poison records are deleted after logging — SQS has no DLQ wiring here by design.
 */
@Component
@ConditionalOnProperty(name = "fraud.ingest.sqs.enabled", havingValue = "true")
public class SqsTransactionSource implements TransactionSource {

    private static final Logger log = LoggerFactory.getLogger(SqsTransactionSource.class);

    private final FraudProperties props;
    private final ObjectMapper mapper;
    private final TransactionProcessor processor;
    private final Counter received;
    private SqsClient sqs;
    private Thread worker;
    private volatile boolean running = true;

    public SqsTransactionSource(FraudProperties props, ObjectMapper mapper,
                                TransactionProcessor processor, MeterRegistry metrics) {
        this.props = props;
        this.mapper = mapper;
        this.processor = processor;
        this.received = Counter.builder("fraud_sqs_received_total").register(metrics);
    }

    @PostConstruct
    void start() {
        FraudProperties.Ingest.Sqs cfg = props.ingest().sqs();
        var builder = SqsClient.builder()
                .region(Region.of(cfg.region()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(cfg.accessKey(), cfg.secretKey())));
        if (!cfg.endpoint().isBlank()) {
            builder.endpointOverride(URI.create(cfg.endpoint()));
        }
        sqs = builder.build();
        sqs.createQueue(CreateQueueRequest.builder().queueName(cfg.queueName()).build());
        worker = Thread.ofVirtual().name("sqs-source").start(this::pollLoop);
        log.info("SQS transaction source started queue={} endpoint={}", cfg.queueName(), cfg.endpoint());
    }

    private void pollLoop() {
        String queueUrl = sqs.getQueueUrl(b -> b.queueName(props.ingest().sqs().queueName())).queueUrl();
        while (running) {
            try {
                for (Message message : sqs.receiveMessage(ReceiveMessageRequest.builder()
                        .queueUrl(queueUrl)
                        .maxNumberOfMessages(10)
                        .waitTimeSeconds(10)
                        .build()).messages()) {
                    received.increment();
                    handle(message, queueUrl);
                }
            } catch (Exception e) {
                if (running) {
                    log.warn("sqs poll failed, backing off: {}", e.toString());
                    sleep(2000);
                }
            }
        }
    }

    private void handle(Message message, String queueUrl) {
        try {
            Transaction txn = mapper.readValue(message.body(), Transaction.class);
            processor.process(txn, System.currentTimeMillis());
        } catch (Exception e) {
            log.error("undecidable SQS message messageId={}", message.messageId(), e);
        }
        sqs.deleteMessage(DeleteMessageRequest.builder()
                .queueUrl(queueUrl).receiptHandle(message.receiptHandle()).build());
    }

    @PreDestroy
    void stop() {
        running = false;
        if (worker != null) {
            worker.interrupt();
        }
        if (sqs != null) {
            sqs.close();
        }
    }

    @Override
    public String transport() {
        return "sqs";
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
