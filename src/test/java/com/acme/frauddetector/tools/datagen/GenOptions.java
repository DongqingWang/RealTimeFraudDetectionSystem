package com.acme.frauddetector.tools.datagen;

import java.util.Map;

public record GenOptions(
        String mode,
        long count,
        String out,
        long seed,
        int rate,
        int threads,
        String brokers,
        String topic,
        int accounts,
        double hotShare,
        int hotAccounts,
        double dupRate,
        double lateRate,
        double malformedRate,
        double poisonRate,
        boolean gzip) {

    public static GenOptions parse(Map<String, String> args) {
        return new GenOptions(
                args.getOrDefault("mode", "file"),
                Long.parseLong(args.getOrDefault("count", "100000")),
                args.getOrDefault("out", "target/datagen"),
                Long.parseLong(args.getOrDefault("seed", String.valueOf(System.nanoTime()))),
                Integer.parseInt(args.getOrDefault("rate", "2000")),
                Integer.parseInt(args.getOrDefault("threads", "4")),
                args.getOrDefault("brokers", "localhost:19092"),
                args.getOrDefault("topic", "fraud.transactions"),
                Integer.parseInt(args.getOrDefault("accounts", "10000")),
                Double.parseDouble(args.getOrDefault("hot-share", "0.4")),
                Integer.parseInt(args.getOrDefault("hot-accounts", "3")),
                Double.parseDouble(args.getOrDefault("dup-rate", "0.0")),
                Double.parseDouble(args.getOrDefault("late-rate", "0.0")),
                Double.parseDouble(args.getOrDefault("malformed-rate", "0.0")),
                Double.parseDouble(args.getOrDefault("poison-rate", "0.0")),
                Boolean.parseBoolean(args.getOrDefault("gzip", "false")));
    }

    public String configFingerprint() {
        return (accounts + ":" + hotShare + ":" + hotAccounts + ":" + dupRate + ":" + lateRate
                + ":" + malformedRate + ":" + poisonRate + ":" + seed);
    }
}
