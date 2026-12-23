package com.acme.frauddetector.tools.datagen;

import java.nio.file.Path;
import java.time.Duration;
import java.util.BitSet;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.TestPropertySource;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(partitions = 2, topics = {"fraud.transactions", "fraud.decisions"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "fraud.topics.partitions=2"
})
class DataGenStreamIT {

    @Value("${spring.embedded.kafka.brokers}")
    private String brokers;

    @Test
    void streamedBatchIsFullyDecidedWithoutLossOrDuplicates(@TempDir Path dir) throws Exception {
        GenOptions options = GenOptions.parse(Map.of(
                "mode", "stream",
                "count", "2000",
                "rate", "20000",
                "threads", "2",
                "brokers", brokers,
                "seed", "1234"));
        TransactionFactory factory = new TransactionFactory(options, "itbatch");
        SeqManifest manifest;
        BitSet sent;
        try (StreamPublisher publisher = new StreamPublisher(options, factory)) {
            manifest = publisher.publish();
            sent = publisher.sentSeqsSnapshot();
            manifest.write(dir, sent);
        }

        DecisionVerifier.Report report = DecisionVerifier.verify(
                brokers, "fraud.decisions", "itbatch", sent, Duration.ofSeconds(15));

        assertThat(report.lost()).isZero();
        assertThat(report.duplicate()).isZero();
        assertThat(report.seenUnique()).isEqualTo(sent.cardinality());
        assertThat(manifest.classCounts()).containsKey("normal");
    }
}
