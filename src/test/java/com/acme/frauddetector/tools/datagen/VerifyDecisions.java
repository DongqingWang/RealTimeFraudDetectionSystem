package com.acme.frauddetector.tools.datagen;

import java.nio.file.Path;
import java.time.Duration;

public final class VerifyDecisions {

    private VerifyDecisions() {
    }

    public static void main(String[] args) throws Exception {
        String brokers = arg(args, "--brokers", "localhost:19092");
        String topic = arg(args, "--topic", "fraud.decisions");
        Path manifestDir = Path.of(arg(args, "--manifest", "target/datagen"));
        boolean expectDedup = Boolean.parseBoolean(arg(args, "--expect-dedup", "false"));
        long idleSeconds = Long.parseLong(arg(args, "--idle-seconds", "10"));
        long maxWaitSeconds = Long.parseLong(arg(args, "--max-wait", "120"));

        SeqManifest.Loaded loaded = SeqManifest.read(manifestDir);
        DecisionVerifier.Report report = DecisionVerifier.verify(
                brokers, topic, loaded.manifest().batchId(), loaded.sentSeqs(),
                Duration.ofSeconds(idleSeconds), Duration.ofSeconds(maxWaitSeconds));
        System.out.printf("[verify] batch=%s sent=%d seen=%d lost=%d dup=%d (expectDedup=%s)%n",
                loaded.manifest().batchId(), loaded.manifest().uniqueCount(),
                report.seenUnique(), report.lost(), report.duplicate(), expectDedup);
        boolean ok = report.lost() == 0 && (!expectDedup || report.duplicate() == 0);
        System.exit(ok ? 0 : 1);
    }

    private static String arg(String[] args, String key, String fallback) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals(key)) {
                return args[i + 1];
            }
        }
        return fallback;
    }
}
