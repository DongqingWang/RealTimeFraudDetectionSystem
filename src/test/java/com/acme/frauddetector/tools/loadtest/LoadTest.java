package com.acme.frauddetector.tools.loadtest;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

import com.acme.frauddetector.tools.datagen.DecisionVerifier;
import com.acme.frauddetector.tools.datagen.GenOptions;
import com.acme.frauddetector.tools.datagen.SeqManifest;
import com.acme.frauddetector.tools.datagen.StreamPublisher;
import com.acme.frauddetector.tools.datagen.TransactionFactory;

/**
 * Load harness: paced publish → drain wait → percentile/breakdown read from the app's
 * actuator → committed markdown summary. Raw manifests stay under target/ (gitignored).
 * Every number in the summary is measured in the run that produced it.
 */
public final class LoadTest {

    private LoadTest() {
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = parse(args);
        int rate = Integer.parseInt(a.getOrDefault("rate", "2000"));
        int duration = Integer.parseInt(a.getOrDefault("duration", "30"));
        String brokers = a.getOrDefault("brokers", "localhost:19092");
        String actuator = a.getOrDefault("actuator", "http://localhost:8080");
        String sha = a.getOrDefault("sha", "unknown");
        Path outDir = Path.of(a.getOrDefault("out", "tools/loadtest/results"));

        long count = (long) rate * duration;
        String batchId = "load-" + sha + "-" + Instant.now().getEpochSecond();
        GenOptions options = GenOptions.parse(Map.of(
                "count", String.valueOf(count),
                "rate", String.valueOf(rate),
                "threads", a.getOrDefault("threads", "4"),
                "seed", a.getOrDefault("seed", "4242"),
                "brokers", brokers));
        TransactionFactory factory = new TransactionFactory(options, batchId);

        Path manifestDir = Path.of("target", "load-" + batchId);
        SeqManifest manifest;
        java.util.BitSet sent;
        long publishStart = System.nanoTime();
        try (StreamPublisher publisher = new StreamPublisher(options, factory)) {
            manifest = publisher.publish();
            sent = publisher.sentSeqsSnapshot();
            manifest.write(manifestDir, sent);
        }
        long publishSeconds = (System.nanoTime() - publishStart) / 1_000_000_000;

        long drainStart = System.nanoTime();
        DecisionVerifier.Report report = DecisionVerifier.verify(
                brokers, "fraud.decisions", batchId, sent, Duration.ofSeconds(20), Duration.ofSeconds(300));
        long drainSeconds = (System.nanoTime() - drainStart) / 1_000_000_000;

        HttpClient http = HttpClient.newHttpClient();
        String prom = fetchText(http, actuator + "/actuator/prometheus");

        Files.createDirectories(outDir);
        Files.createDirectories(outDir);
        Path result = outDir.resolve("run-%s.md".formatted(batchId));
        StringBuilder md = new StringBuilder();
        md.append("# Load run %s\n\n".formatted(batchId));
        md.append("## Environment\n");
        md.append("- os: %s %s\n".formatted(System.getProperty("os.name"), System.getProperty("os.arch")));
        md.append("- jvm: %s (build target: release 21)\n".formatted(System.getProperty("java.version")));
        md.append("- cpus: %d\n".formatted(Runtime.getRuntime().availableProcessors()));
        md.append("- brokers: %s (single-node Redpanda, compose)\n".formatted(brokers));
        md.append("- app: fraud-detector jar, commit %s, single instance, listener concurrency 3\n".formatted(sha));
        md.append("- load: rate=%d/s duration=%ds threads=%s seed=%s count=%d\n\n"
                .formatted(rate, duration, a.getOrDefault("threads", "4"), a.getOrDefault("seed", "4242"), count));
        md.append("## Results\n");
        md.append("- decided: %d / sent %d — lost=%d dup=%d\n"
                .formatted(report.seenUnique(), manifest.uniqueCount(), report.lost(), report.duplicate()));
        md.append("- publish phase: %ds; drain+verify phase: %ds; achieved decide rate: %.1f rec/s\n"
                .formatted(publishSeconds, drainSeconds,
                        report.seenUnique() / Math.max(1.0, (publishSeconds + drainSeconds))));
        md.append("- e2e latency seconds (producer ts → decision published): p50=%s p95=%s p99=%s count=%s\n".formatted(
                promValue(prom, "fraud_e2e_latency_seconds", "quantile=\"0.5\""),
                promValue(prom, "fraud_e2e_latency_seconds", "quantile=\"0.95\""),
                promValue(prom, "fraud_e2e_latency_seconds", "quantile=\"0.99\""),
                promValue(prom, "fraud_e2e_latency_seconds_count", null)));
        for (String stage : new String[]{"deserialize", "rules", "publish"}) {
            double sum = Double.parseDouble(promValue(prom, "fraud_pipeline_seconds_sum", "stage=\"" + stage + "\""));
            double calls = Double.parseDouble(promValue(prom, "fraud_pipeline_seconds_count", "stage=\"" + stage + "\""));
            md.append("- stage %s: mean=%.6fs over %.0f calls\n".formatted(stage, calls == 0 ? 0 : sum / calls, calls));
        }
        if (!a.getOrDefault("note", "").isEmpty()) {
            md.append("- note: %s\n".formatted(a.get("note")));
        }
        md.append("\n## Reproduce\n\n```\nmake load RATE=%d DURATION=%d BROKERS=%s ACTUATOR=%s\n```\n"
                .formatted(rate, duration, brokers, actuator));
        Files.writeString(result, md.toString());
        System.out.printf("[loadtest] wrote %s lost=%d dup=%d%n", result, report.lost(), report.duplicate());
        if (report.lost() != 0 || report.duplicate() != 0) {
            System.exit(1);
        }
    }

    private static String fetchText(HttpClient http, String url) {
        try {
            HttpResponse<String> response = http.send(
                    HttpRequest.newBuilder(URI.create(url)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            return response.statusCode() == 200 ? response.body() : "";
        } catch (Exception e) {
            return "";
        }
    }

    private static String promValue(String prometheusText, String metricName, String requiredLabels) {
        for (String line : prometheusText.split("\n")) {
            if (line.startsWith("#")) {
                continue;
            }
            int space = line.lastIndexOf(' ');
            if (space < 0) {
                continue;
            }
            String key = line.substring(0, space);
            if (!key.startsWith(metricName)) {
                continue;
            }
            if (requiredLabels == null ? key.contains("{") : !key.contains(requiredLabels)) {
                continue;
            }
            return line.substring(space + 1);
        }
        return "NaN";
    }

    private static Map<String, String> parse(String[] args) {
        Map<String, String> map = new LinkedHashMap<>();
        for (int i = 0; i < args.length - 1; i += 2) {
            if (args[i].startsWith("--")) {
                map.put(args[i].substring(2), args[i + 1]);
            } else {
                map.put(args[i], args[i + 1]);
            }
        }
        return map;
    }
}
