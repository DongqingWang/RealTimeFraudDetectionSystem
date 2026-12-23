package com.acme.frauddetector.tools.datagen;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.Map;

import tools.jackson.databind.ObjectMapper;

/**
 * manifest.json + sent.seqbitset: verification at scale compares bitsets
 * (100M seqs ≈ 12.5 MB) instead of hashing id lists.
 */
public record SeqManifest(String batchId,
                          long seqMin,
                          long seqMax,
                          long uniqueCount,
                          long dupCount,
                          Map<String, Long> classCounts,
                          Map<String, Object> config) {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public void write(Path dir, BitSet sentSeqs) throws IOException {
        Files.createDirectories(dir);
        MAPPER.writeValue(dir.resolve("manifest.json").toFile(), this);
        Files.write(dir.resolve("sent.seqbitset"), sentSeqs.toByteArray());
    }

    public static Loaded read(Path dir) throws IOException {
        SeqManifest manifest = MAPPER.readValue(
                Files.readString(dir.resolve("manifest.json")), SeqManifest.class);
        BitSet sent = BitSet.valueOf(Files.readAllBytes(dir.resolve("sent.seqbitset")));
        return new Loaded(manifest, sent);
    }

    public record Loaded(SeqManifest manifest, BitSet sentSeqs) {
    }
}
