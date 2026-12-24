package com.acme.frauddetector.ingest;

import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;
import com.acme.frauddetector.tools.datagen.GenOptions;
import com.acme.frauddetector.tools.datagen.TransactionFactory;

/**
 * Demo-only traffic source. Lives in test scope so the product jar carries no demo or
 * load-tooling code; `make demo` runs the app with the test classpath on purpose.
 */
@Component
public class SyntheticSource implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(SyntheticSource.class);

    private final FraudProperties props;
    private final KafkaTemplate<String, String> kafka;

    public SyntheticSource(FraudProperties props, KafkaTemplate<String, String> kafka) {
        this.props = props;
        this.kafka = kafka;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        FraudProperties.Demo.Source source = props.demo().source();
        if (!source.enabled()) {
            return;
        }
        GenOptions options = GenOptions.parse(Map.of(
                "seed", String.valueOf(source.seed()),
                "count", String.valueOf(source.count())));
        TransactionFactory factory = new TransactionFactory(options, "demo");
        for (long seq = 0; seq < source.count(); seq++) {
            String dataClass = factory.dataClassFor(seq);
            String json = factory.render(seq, dataClass);
            int keyStart = json.indexOf("\"accountId\":\"") + 13;
            String accountId = json.substring(keyStart, json.indexOf('"', keyStart));
            kafka.send(props.topics().transactions(), accountId, json).get();
        }
        log.info("published {} synthetic transactions (seed={}, class mix from factory)",
                source.count(), source.seed());
    }
}
