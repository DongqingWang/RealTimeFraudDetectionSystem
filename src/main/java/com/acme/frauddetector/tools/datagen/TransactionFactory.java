package com.acme.frauddetector.tools.datagen;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import java.util.function.LongSupplier;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Builds one synthetic transaction record as wire JSON. Test-only metadata lives under
 * "_test" so the domain record stays clean; the seq embedded in txnId is what makes
 * loss/duplicate verification possible at scale.
 */
public final class TransactionFactory {

    public static final String CLASS_NORMAL = "normal";
    public static final String CLASS_OVER = "over";
    public static final String CLASS_WATCH = "watch";
    public static final String CLASS_LATE = "late";
    public static final String CLASS_DUP = "dup";
    public static final String CLASS_MALFORMED = "malformed";
    public static final String CLASS_POISON = "poison";

    private static final String[] CURRENCIES = {"USD", "EUR", "GBP", "SGD"};
    private static final String[] COUNTRIES = {"US", "DE", "SG", "GB", "HK"};
    private static final String[] CHANNELS = {"card", "wallet", "bank_transfer"};

    private final GenOptions options;
    private final Random random;
    private final Zipfian zipf;
    private final ObjectMapper mapper;
    private final String batchId;
    private final LongSupplier clockMs;

    public TransactionFactory(GenOptions options, String batchId) {
        this(options, batchId, System::currentTimeMillis);
    }

    public TransactionFactory(GenOptions options, String batchId, LongSupplier clockMs) {
        this.options = options;
        this.random = new Random(options.seed());
        this.zipf = new Zipfian(Math.max(1, options.accounts() - options.hotAccounts()), 1.0, random);
        this.mapper = new ObjectMapper();
        this.batchId = batchId;
        this.clockMs = clockMs;
    }

    public String batchId() {
        return batchId;
    }

    public String txnIdFor(long seq) {
        return "%s-%012d".formatted(batchId, seq);
    }

    public static long seqOf(String txnId) {
        return Long.parseLong(txnId.substring(txnId.lastIndexOf('-') + 1));
    }

    public String dataClassFor(long seq) {
        double u = random.nextDouble();
        double c = options.poisonRate();
        if (u < c) {
            return CLASS_POISON;
        }
        c += options.malformedRate();
        if (u < c) {
            return CLASS_MALFORMED;
        }
        c += options.lateRate();
        if (u < c) {
            return CLASS_LATE;
        }
        c += options.dupRate();
        if (u < c && seq > 0) {
            return CLASS_DUP;
        }
        double r = random.nextDouble();
        if (r < 0.05) {
            return CLASS_WATCH;
        }
        if (r < 0.15) {
            return CLASS_OVER;
        }
        return CLASS_NORMAL;
    }

    public String render(long seq, String dataClass) {
        long effectiveSeq = dataClass.equals(CLASS_DUP)
                ? Math.max(0, seq - 1 - random.nextInt(10))
                : seq;
        ObjectNode node = mapper.createObjectNode();
        node.put("txnId", txnIdFor(effectiveSeq));
        node.put("accountId", accountIdFor(dataClass));
        node.put("amountMinor", amountFor(dataClass));
        node.put("currency", CURRENCIES[random.nextInt(CURRENCIES.length)]);
        node.put("merchantId", "merchant-%04d".formatted(random.nextInt(500)));
        node.put("countryCode", COUNTRIES[random.nextInt(COUNTRIES.length)]);
        node.put("channel", CHANNELS[random.nextInt(CHANNELS.length)]);
        node.put("occurredAt", occurredAtFor(dataClass).toString());
        node.put("cardToken", "tok_%012d".formatted(effectiveSeq));
        ObjectNode test = node.putObject("_test");
        test.put("seq", effectiveSeq);
        test.put("batchId", batchId);
        test.put("dataClass", dataClass);
        test.put("producedAtEpochMs", clockMs.getAsLong());
        String json = mapper.writeValueAsString(node);
        if (dataClass.equals(CLASS_MALFORMED)) {
            return json.replaceFirst("\"amountMinor\":\\d+", "\"amountMinor\":\"not-a-number\"");
        }
        if (dataClass.equals(CLASS_POISON)) {
            return json.substring(0, Math.max(1, json.length() - 12));
        }
        return json;
    }

    private String accountIdFor(String dataClass) {
        if (dataClass.equals(CLASS_WATCH)) {
            return "acct-watch-1";
        }
        if (random.nextDouble() < options.hotShare()) {
            return "acct-hot-%d".formatted(random.nextInt(Math.max(1, options.hotAccounts())));
        }
        return "acct-%06d".formatted(zipf.next());
    }

    private long amountFor(String dataClass) {
        double logNormal = Math.exp(random.nextGaussian() * 0.8 + 8);
        long base = Math.max(100, (long) logNormal);
        return dataClass.equals(CLASS_OVER) ? base + 10_000_000L : base;
    }

    private Instant occurredAtFor(String dataClass) {
        Instant now = Instant.ofEpochMilli(clockMs.getAsLong());
        if (dataClass.equals(CLASS_LATE)) {
            return now.minusSeconds(600);
        }
        return now.minusMillis(random.nextInt(5000));
    }

    public Map<String, Object> snapshotConfig() {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("batchId", batchId);
        config.put("seed", options.seed());
        config.put("accounts", options.accounts());
        config.put("hotShare", options.hotShare());
        config.put("hotAccounts", options.hotAccounts());
        config.put("dupRate", options.dupRate());
        config.put("lateRate", options.lateRate());
        config.put("malformedRate", options.malformedRate());
        config.put("poisonRate", options.poisonRate());
        return config;
    }
}
