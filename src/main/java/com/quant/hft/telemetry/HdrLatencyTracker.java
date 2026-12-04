package com.quant.hft.telemetry;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.Arrays;

/**
 * Zero-allocation nanosecond latency histogram + JVM GC pause auditor.
 */
public final class HdrLatencyTracker {

    private final long[] samples;
    private int count = 0;

    public HdrLatencyTracker(int maxSamples) {
        this.samples = new long[maxSamples];
    }

    public void record(long latencyNs) {
        if (count < samples.length) {
            samples[count++] = latencyNs;
        }
    }

    public void printReport(String title) {
        if (count == 0) return;
        Arrays.sort(samples, 0, count);
        System.out.printf("  %-30s (n=%d)%n", title, count);
        System.out.printf("    p50    : %,d ns%n", pct(0.50));
        System.out.printf("    p90    : %,d ns%n", pct(0.90));
        System.out.printf("    p99    : %,d ns%n", pct(0.99));
        System.out.printf("    p99.9  : %,d ns%n", pct(0.999));
        System.out.printf("    p99.99 : %,d ns%n", pct(0.9999));
    }

    private long pct(double p) {
        int idx = (int) (p * (count - 1));
        return samples[idx];
    }

    public static long totalGcCount() {
        long total = 0;
        for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
            long c = gc.getCollectionCount();
            if (c > 0) total += c;
        }
        return total;
    }
}
