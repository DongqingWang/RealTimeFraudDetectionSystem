package com.acme.frauddetector.tools.datagen;

import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Paced multi-threaded publisher. The token bucket is primed empty so a fresh run
 * cannot front-load a burst; loss/dup verification relies on the manifest bitset
 * written at shutdown.
 */
public final class StreamPublisher implements AutoCloseable {

    private final GenOptions options;
    private final TransactionFactory factory;
    private final KafkaProducer<String, String> producer;
    private final BitSet sentSeqs = new BitSet();
    private final Map<String, Long> classCounts = new ConcurrentHashMap<>();
    private final AtomicLong dupCount = new AtomicLong();
    private final AtomicLong sendErrors = new AtomicLong();
    private final Object bitsetLock = new Object();
    private final long nanosPerPermit;
    private long nextFreeNanos;

    public StreamPublisher(GenOptions options, TransactionFactory factory) {
        this.options = options;
        this.factory = factory;
        this.producer = new KafkaProducer<>(producerProps(options));
        this.nanosPerPermit = 1_000_000_000L / Math.max(1, options.rate());
        this.nextFreeNanos = System.nanoTime();
    }

    private static Properties producerProps(GenOptions options) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, options.brokers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "20");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "262144");
        return props;
    }

    public SeqManifest publish() throws InterruptedException {
        AtomicLong cursor = new AtomicLong(0);
        Thread[] workers = new Thread[options.threads()];
        for (int i = 0; i < workers.length; i++) {
            workers[i] = new Thread(() -> {
                while (true) {
                    long seq = cursor.getAndIncrement();
                    if (seq >= options.count()) {
                        return;
                    }
                    acquirePermit();
                    String dataClass = factory.dataClassFor(seq);
                    String json = factory.render(seq, dataClass);
                    long effectiveSeq = TransactionFactory.seqOf(parseTxnId(json));
                    producer.send(new ProducerRecord<>(options.topic(),
                            accountIdOf(json), json),
                            (metadata, ex) -> record(effectiveSeq, dataClass, seq, ex));
                }
            }, "datagen-" + i);
            workers[i].start();
        }
        for (Thread worker : workers) {
            worker.join();
        }
        producer.flush();
        if (sendErrors.get() > 0) {
            throw new IllegalStateException(sendErrors.get() + " sends failed; manifest not written");
        }
        return manifest();
    }

    private void record(long effectiveSeq, String dataClass, long seq, Exception ex) {
        if (ex != null) {
            sendErrors.incrementAndGet();
            return;
        }
        classCounts.merge(dataClass, 1L, Long::sum);
        // undecidable classes never produce a decision, so they must not enter the
        // sent-bitset or every loss assertion would report them as lost
        boolean decidable = !dataClass.equals(TransactionFactory.CLASS_MALFORMED)
                && !dataClass.equals(TransactionFactory.CLASS_POISON);
        synchronized (bitsetLock) {
            if (sentSeqs.get((int) effectiveSeq)) {
                dupCount.incrementAndGet();
            } else if (decidable) {
                sentSeqs.set((int) effectiveSeq);
            }
        }
        if (options.count() >= 500_000 && seq % 500_000 == 0) {
            System.out.printf("[datagen] published %d/%d%n", seq, options.count());
        }
    }

    private SeqManifest manifest() {
        long cardinality;
        synchronized (bitsetLock) {
            cardinality = sentSeqs.cardinality();
        }
        return new SeqManifest(factory.batchId(), 0, options.count() - 1,
                cardinality, dupCount.get(), Map.copyOf(classCounts), factory.snapshotConfig());
    }

    public BitSet sentSeqsSnapshot() {
        synchronized (bitsetLock) {
            return (BitSet) sentSeqs.clone();
        }
    }

    private void acquirePermit() {
        long waitNanos;
        synchronized (this) {
            long now = System.nanoTime();
            if (nextFreeNanos < now) {
                nextFreeNanos = now;
            }
            nextFreeNanos += nanosPerPermit;
            waitNanos = nextFreeNanos - now;
        }
        if (waitNanos > 0) {
            long millis = waitNanos / 1_000_000;
            int nanos = (int) (waitNanos % 1_000_000);
            try {
                Thread.sleep(millis, nanos);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static String parseTxnId(String json) {
        int from = json.indexOf("\"txnId\":\"") + 9;
        return json.substring(from, json.indexOf('"', from));
    }

    private static String accountIdOf(String json) {
        int from = json.indexOf("\"accountId\":\"") + 13;
        return json.substring(from, json.indexOf('"', from));
    }

    @Override
    public void close() {
        producer.close();
    }

    public Map<String, Long> classCounts() {
        return new HashMap<>(classCounts);
    }
}
