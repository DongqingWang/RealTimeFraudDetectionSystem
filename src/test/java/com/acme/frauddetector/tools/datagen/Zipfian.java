package com.acme.frauddetector.tools.datagen;

import java.util.Arrays;
import java.util.Random;

/**
 * O(log n) per draw after O(n) setup: cumulative-density table plus binary search.
 * Hot accounts are handled outside (uniform over a fixed small set) so the requested
 * hot share is exact rather than emergent.
 */
final class Zipfian {

    private final double[] cdf;
    private final Random random;

    Zipfian(int items, double exponent, Random random) {
        this.random = random;
        this.cdf = new double[items];
        double sum = 0;
        for (int i = 0; i < items; i++) {
            sum += 1.0 / Math.pow(i + 1, exponent);
            cdf[i] = sum;
        }
        for (int i = 0; i < items; i++) {
            cdf[i] /= sum;
        }
    }

    int next() {
        int idx = Arrays.binarySearch(cdf, random.nextDouble());
        if (idx < 0) {
            idx = -idx - 1;
        }
        return Math.min(idx, cdf.length - 1);
    }
}
