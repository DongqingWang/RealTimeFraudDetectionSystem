package com.acme.frauddetector.tools.datagen;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TransactionFactoryTest {

    private static GenOptions options(Map<String, String> overrides) {
        Map<String, String> args = new HashMap<>(Map.of(
                "mode", "file", "count", "1000", "seed", "42",
                "hot-share", "0.5", "hot-accounts", "3", "accounts", "100"));
        args.putAll(overrides);
        return GenOptions.parse(args);
    }

    @Test
    void sameSeedProducesIdenticalRecords() {
        TransactionFactory first = new TransactionFactory(options(Map.of()), "batch-a", () -> 1_700_000_000_000L);
        TransactionFactory second = new TransactionFactory(options(Map.of()), "batch-a", () -> 1_700_000_000_000L);
        for (long seq = 0; seq < 50; seq++) {
            String dataClass = first.dataClassFor(seq);
            assertThat(second.dataClassFor(seq)).isEqualTo(dataClass);
            assertThat(second.render(seq, dataClass)).isEqualTo(first.render(seq, dataClass));
        }
    }

    @Test
    void txnIdEmbedsSeqAndRoundTrips() {
        TransactionFactory factory = new TransactionFactory(options(Map.of()), "batch-z");
        assertThat(TransactionFactory.seqOf(factory.txnIdFor(123456L))).isEqualTo(123456L);
    }

    @Test
    void watchAndOverClassesBehaveAsContracted() {
        TransactionFactory factory = new TransactionFactory(options(Map.of()), "batch-c");
        String watch = factory.render(1, TransactionFactory.CLASS_WATCH);
        assertThat(watch).contains("\"accountId\":\"acct-watch-1\"");
        String over = factory.render(2, TransactionFactory.CLASS_OVER);
        long amount = Long.parseLong(over.replaceAll(".*\"amountMinor\":(\\d+).*", "$1"));
        assertThat(amount).isGreaterThan(10_000_000L);
    }

    @Test
    void lateRecordsAreTenMinutesInThePast() {
        TransactionFactory factory = new TransactionFactory(options(Map.of()), "batch-l");
        String json = factory.render(5, TransactionFactory.CLASS_LATE);
        String occurredAt = json.replaceAll(".*\"occurredAt\":\"([^\"]+)\".*", "$1");
        assertThat(java.time.Duration.between(Instant.parse(occurredAt), Instant.now()))
                .isBetween(java.time.Duration.ofMinutes(9), java.time.Duration.ofMinutes(11));
    }

    @Test
    void malformedAndPoisonAreUndecodable() {
        TransactionFactory factory = new TransactionFactory(options(Map.of()), "batch-m");
        assertThat(factory.render(7, TransactionFactory.CLASS_MALFORMED)).contains("not-a-number");
        assertThat(factory.render(8, TransactionFactory.CLASS_POISON)).doesNotEndWith("}");
    }

    @Test
    void hotAccountsReceiveAtLeastRequestedShare() {
        TransactionFactory factory = new TransactionFactory(options(Map.of()), "batch-h");
        long hot = 0;
        int total = 20_000;
        for (long seq = 0; seq < total; seq++) {
            String json = factory.render(seq, factory.dataClassFor(seq));
            if (json.contains("\"accountId\":\"acct-hot-")) {
                hot++;
            }
        }
        assertThat((double) hot / total).isGreaterThanOrEqualTo(0.45);
    }
}
