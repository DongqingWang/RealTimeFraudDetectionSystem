package com.acme.frauddetector.tools.datagen;

import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.zip.GZIPOutputStream;

public final class DataGen {

    private DataGen() {
    }

    public static void main(String[] args) throws Exception {
        GenOptions options = GenOptions.parse(parseArgs(args));
        String batchId = "b%012d".formatted(System.currentTimeMillis() % 1_000_000_000_000L);
        System.out.printf("[datagen] batch=%s seed=%d mode=%s count=%d%n",
                batchId, options.seed(), options.mode(), options.count());
        TransactionFactory factory = new TransactionFactory(options, batchId);
        Path outDir = Path.of(options.out());

        if (options.mode().equals("stream")) {
            try (StreamPublisher publisher = new StreamPublisher(options, factory)) {
                SeqManifest manifest = publisher.publish();
                manifest.write(outDir, publisher.sentSeqsSnapshot());
                System.out.printf("[datagen] streamed unique=%d dup=%d classes=%s manifest=%s%n",
                        manifest.uniqueCount(), manifest.dupCount(), manifest.classCounts(), outDir);
            }
            return;
        }

        BitSet sent = new BitSet();
        Map<String, Long> classCounts = new HashMap<>();
        long dupCount = 0;
        Path file = outDir.resolve("part-0000.jsonl" + (options.gzip() ? ".gz" : ""));
        Files.createDirectories(outDir);
        try (Writer writer = newWriter(file, options.gzip())) {
            for (long seq = 0; seq < options.count(); seq++) {
                String dataClass = factory.dataClassFor(seq);
                String json = factory.render(seq, dataClass);
                writer.write(json);
                writer.write('\n');
                int txnIdStart = json.indexOf("\"txnId\":\"") + 9;
                long effectiveSeq = TransactionFactory.seqOf(
                        json.substring(txnIdStart, json.indexOf('"', txnIdStart)));
                classCounts.merge(dataClass, 1L, Long::sum);
                boolean decidable = !dataClass.equals(TransactionFactory.CLASS_MALFORMED)
                        && !dataClass.equals(TransactionFactory.CLASS_POISON);
                if (sent.get((int) effectiveSeq)) {
                    dupCount++;
                } else if (decidable) {
                    sent.set((int) effectiveSeq);
                }
            }
        }
        SeqManifest manifest = new SeqManifest(batchId, 0, options.count() - 1,
                sent.cardinality(), dupCount, Map.copyOf(classCounts), factory.snapshotConfig());
        manifest.write(outDir, sent);
        System.out.printf("[datagen] wrote %d records to %s unique=%d dup=%d classes=%s%n",
                options.count(), file, sent.cardinality(), dupCount, classCounts);
    }

    private static Writer newWriter(Path file, boolean gzip) throws Exception {
        var out = Files.newOutputStream(file);
        return new BufferedWriter(gzip ? new OutputStreamWriter(new GZIPOutputStream(out))
                : new OutputStreamWriter(out), 1 << 23);
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> map = new LinkedHashMap<>();
        int i = 0;
        if (args.length > 0 && !args[0].startsWith("--")) {
            map.put("mode", args[0]);
            i = 1;
        }
        for (; i < args.length - 1; i += 2) {
            if (!args[i].startsWith("--")) {
                throw new IllegalArgumentException("expected --key value, got " + args[i]);
            }
            map.put(args[i].substring(2), args[i + 1]);
        }
        return map;
    }
}
