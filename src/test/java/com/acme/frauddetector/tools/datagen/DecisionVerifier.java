package com.acme.frauddetector.tools.datagen;

import java.time.Duration;
import java.util.BitSet;
import java.util.Map;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * Loss/duplicate verification by bitset diff. Corrections (OCB-4-2) repeat a txnId by
 * design and are excluded from the duplicate count.
 */
public final class DecisionVerifier {

    public record Report(long lost, long duplicate, long seenUnique) {
    }

    private DecisionVerifier() {
    }

    public static Report verify(String brokers, String topic, String batchId,
                                BitSet sent, Duration idleTimeout) {
        return verify(brokers, topic, batchId, sent, idleTimeout, Duration.ofSeconds(120));
    }

    public static Report verify(String brokers, String topic, String batchId,
                                BitSet sent, Duration idleTimeout, Duration maxWait) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "verify-" + batchId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        BitSet seen = new BitSet();
        long duplicates = 0;
        long start = System.currentTimeMillis();
        long lastProgress = start;
        long idleDeadline = lastProgress + idleTimeout.toMillis();
        long maxDeadline = start + maxWait.toMillis();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(java.util.List.of(topic));
            while (System.currentTimeMillis() < idleDeadline && System.currentTimeMillis() < maxDeadline) {
                int before = seen.cardinality();
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(300))) {
                    String value = record.value();
                    int idx = value.indexOf("\"txnId\":\"" + batchId + "-");
                    if (idx < 0) {
                        continue;
                    }
                    int from = idx + 9;
                    int end = value.indexOf('"', from);
                    long seq = TransactionFactory.seqOf(value.substring(from, end));
                    if (seen.get((int) seq)) {
                        if (!value.contains("\"correction\":true")) {
                            duplicates++;
                        }
                    } else {
                        seen.set((int) seq);
                    }
                }
                if (seen.cardinality() > before) {
                    lastProgress = System.currentTimeMillis();
                    idleDeadline = lastProgress + idleTimeout.toMillis();
                }
                if (seen.cardinality() >= sent.cardinality()) {
                    break;
                }
            }
        }
        BitSet missing = (BitSet) sent.clone();
        missing.andNot(seen);
        return new Report(missing.cardinality(), duplicates, seen.cardinality());
    }

    public static Map<String, Object> summary(Report report) {
        return Map.of("lost", report.lost(), "duplicate", report.duplicate(),
                "seenUnique", report.seenUnique());
    }
}
