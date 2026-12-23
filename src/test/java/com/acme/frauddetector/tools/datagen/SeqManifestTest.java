package com.acme.frauddetector.tools.datagen;

import java.nio.file.Path;
import java.util.BitSet;
import java.util.Map;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

class SeqManifestTest {

    @Test
    void manifestAndBitsetRoundTrip(@TempDir Path dir) throws Exception {
        BitSet sent = new BitSet();
        Random random = new Random(7);
        for (int i = 0; i < 1000; i++) {
            sent.set(random.nextInt(100_000));
        }
        SeqManifest manifest = new SeqManifest("batch-r", 0, 99_999, sent.cardinality(), 12,
                Map.of("normal", 900L, "dup", 12L), Map.of("seed", 7L));
        manifest.write(dir, sent);

        SeqManifest.Loaded loaded = SeqManifest.read(dir);
        assertThat(loaded.sentSeqs()).isEqualTo(sent);
        assertThat(loaded.manifest().batchId()).isEqualTo("batch-r");
        assertThat(loaded.manifest().uniqueCount()).isEqualTo(sent.cardinality());
        assertThat(loaded.manifest().classCounts()).containsEntry("dup", 12L);
    }
}
