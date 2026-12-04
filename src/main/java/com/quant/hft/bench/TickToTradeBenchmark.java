package com.quant.hft.bench;

import com.quant.hft.book.OffHeapOrderBook;
import com.quant.hft.feed.AbFeedArbitrator;
import com.quant.hft.ipc.OffHeapSpscRingBuffer;
import com.quant.hft.net.TcpRecoveryClient;
import com.quant.hft.net.TcpRecoveryServer;
import com.quant.hft.net.UdpFeedTransport;
import com.quant.hft.protocol.ItchWireCodec;
import com.quant.hft.telemetry.HdrLatencyTracker;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * End-to-End Benchmark Harness:
 *   [1] 1,000,000-event Off-Heap SPSC + Zero-GC OrderBook Engine
 *   [2] Live Dual-Line UDP A/B Arbitrator (with 2% Line-A drops + 0.1% Dual-Line drops
 *       recovered via TCP_NODELAY Retransmission) -> OffHeapSpscRingBuffer -> OrderBook
 */
public final class TickToTradeBenchmark {

    public static void main(String[] args) throws Exception {
        final int numEvents = 1_000_000;
        final long minPrice = 9000L;
        final long maxPrice = 11000L;
        final long midPrice = 10000L;

        System.out.println("=== Java 17 Zero-GC OS & Networking A/B Multicast Arbitrator Benchmark ===");

        // Pre-generate 1M synthetic 40B ITCH packets in one contiguous off-heap buffer
        ByteBuffer eventsDirect = ByteBuffer.allocateDirect(numEvents * ItchWireCodec.PACKET_BYTES)
                                            .order(ByteOrder.BIG_ENDIAN);
        Random rng = new Random(42L);
        int[] liveIds = new int[numEvents];
        int liveCount = 0;
        long nextOrderId = 1L;

        for (int i = 0; i < numEvents; i++) {
            int roll = rng.nextInt(100);
            int off = i * ItchWireCodec.PACKET_BYTES;
            if (roll < 25 && liveCount > 0) {
                int pick = rng.nextInt(liveCount);
                long id = liveIds[pick];
                liveIds[pick] = liveIds[--liveCount];
                ItchWireCodec.encode(eventsDirect, off, i + 1L, id, 0L, 0L, 0,
                        ItchWireCodec.MSG_CANCEL, ItchWireCodec.SIDE_BUY, ItchWireCodec.TYPE_LIMIT, (byte) 'A');
            } else {
                long id = nextOrderId++;
                byte side = (rng.nextBoolean()) ? ItchWireCodec.SIDE_BUY : ItchWireCodec.SIDE_SELL;
                long price = Math.max(minPrice, Math.min(maxPrice, midPrice + Math.round(rng.nextGaussian() * 12.0)));
                int qty = 1 + rng.nextInt(100);
                byte type = (roll >= 90) ? ((roll >= 95) ? ItchWireCodec.TYPE_MARKET : ItchWireCodec.TYPE_IOC)
                                         : ItchWireCodec.TYPE_LIMIT;
                if (type == ItchWireCodec.TYPE_LIMIT) {
                    liveIds[liveCount++] = (int) id;
                }
                ItchWireCodec.encode(eventsDirect, off, i + 1L, id, price, 0L, qty,
                        ItchWireCodec.MSG_ADD, side, type, (byte) 'A');
            }
        }

        // Warmup JIT
        OffHeapOrderBook warmup = new OffHeapOrderBook(minPrice, maxPrice, 60_000);
        for (int i = 0; i < 50_000; i++) {
            warmup.processPacket(eventsDirect, i * ItchWireCodec.PACKET_BYTES);
        }

        // [1] 1M-Event Zero-GC Core OrderBook Benchmark
        OffHeapOrderBook coreBook = new OffHeapOrderBook(minPrice, maxPrice, numEvents + 10);
        HdrLatencyTracker coreTracker = new HdrLatencyTracker(numEvents);

        long gcBefore = HdrLatencyTracker.totalGcCount();
        long t0 = System.nanoTime();
        for (int i = 0; i < numEvents; i++) {
            int off = i * ItchWireCodec.PACKET_BYTES;
            long s0 = System.nanoTime();
            coreBook.processPacket(eventsDirect, off);
            long s1 = System.nanoTime();
            coreTracker.record(s1 - s0);
        }
        long t1 = System.nanoTime();
        long gcAfter = HdrLatencyTracker.totalGcCount();

        double coreSec = (t1 - t0) / 1e9;
        System.out.printf("%n[1] Zero-GC Off-Heap OrderBook (1,000,000 events):%n");
        System.out.printf("  Throughput : %.2f M ops/sec (%.2f ms)%n", (numEvents / coreSec) / 1e6, coreSec * 1000.0);
        System.out.printf("  Trades     : %,d | Volume: %,d | GC Pauses During Hot Path: %d%n",
                coreBook.totalTrades(), coreBook.totalVolume(), (gcAfter - gcBefore));
        coreTracker.printReport("Core OrderBook Latency");

        // [2] Live Dual-Line UDP A/B Arbitrator + TCP Recovery -> SPSC -> OrderBook
        final int udpEvents = 10_000;
        OffHeapSpscRingBuffer spsc = new OffHeapSpscRingBuffer(16384, ItchWireCodec.PACKET_BYTES);
        OffHeapOrderBook abBook = new OffHeapOrderBook(minPrice, maxPrice, udpEvents + 10);
        HdrLatencyTracker wireTracker = new HdrLatencyTracker(udpEvents);

        try (TcpRecoveryServer tcpServer = new TcpRecoveryServer("127.0.0.1", 0, eventsDirect, udpEvents);
             UdpFeedTransport rxA = UdpFeedTransport.bindReceiver("127.0.0.1", 0, 4 * 1024 * 1024);
             UdpFeedTransport rxB = UdpFeedTransport.bindReceiver("127.0.0.1", 0, 4 * 1024 * 1024);
             UdpFeedTransport txA = UdpFeedTransport.connectSender("127.0.0.1", rxA.boundPort(), 4 * 1024 * 1024);
             UdpFeedTransport txB = UdpFeedTransport.connectSender("127.0.0.1", rxB.boundPort(), 4 * 1024 * 1024)) {

            tcpServer.start();
            TcpRecoveryClient tcpClient = new TcpRecoveryClient("127.0.0.1", tcpServer.port());
            AbFeedArbitrator arbitrator = new AbFeedArbitrator(rxA, rxB, tcpClient, spsc);

            AtomicBoolean doneFeeding = new AtomicBoolean(false);
            AtomicBoolean doneArb = new AtomicBoolean(false);
            Thread consumerThread = new Thread(() -> {
                ByteBuffer slotBuf = ByteBuffer.allocateDirect(ItchWireCodec.PACKET_BYTES)
                                               .order(ByteOrder.BIG_ENDIAN);
                int processed = 0;
                while (processed < udpEvents) {
                    if (spsc.tryPopTo(slotBuf, 0)) {
                        abBook.processPacket(slotBuf, 0);
                        long sentNs = ItchWireCodec.sendTimestampNs(slotBuf, 0);
                        if (sentNs > 0) {
                            wireTracker.record(System.nanoTime() - sentNs);
                        }
                        processed++;
                    } else if (doneArb.get() && spsc.isEmpty()) {
                        break;
                    } else {
                        Thread.onSpinWait();
                    }
                }
            }, "orderbook-consumer");

            Thread arbThread = new Thread(() -> {
                while (!doneFeeding.get()) {
                    try {
                        arbitrator.pollOnce();
                    } catch (Exception ignored) {}
                }
                try {
                    // Drain final UDP packets + recover any dual-dropped sequences over TCP
                    long drainUntil = System.nanoTime() + 15_000_000L;
                    while (System.nanoTime() < drainUntil) {
                        arbitrator.pollOnce();
                    }
                    arbitrator.recoverOutstandingGaps(udpEvents);
                } catch (Exception ignored) {}
                doneArb.set(true);
            }, "ab-arbitrator");

            long gcAbBefore = HdrLatencyTracker.totalGcCount();
            consumerThread.start();
            arbThread.start();

            ByteBuffer pktA = ByteBuffer.allocateDirect(ItchWireCodec.PACKET_BYTES).order(ByteOrder.BIG_ENDIAN);
            ByteBuffer pktB = ByteBuffer.allocateDirect(ItchWireCodec.PACKET_BYTES).order(ByteOrder.BIG_ENDIAN);

            long uStart = System.nanoTime();
            for (int i = 0; i < udpEvents; i++) {
                int off = i * ItchWireCodec.PACKET_BYTES;
                long ts = System.nanoTime();
                eventsDirect.putLong(off + 24, ts);

                for (int b = 0; b < ItchWireCodec.PACKET_BYTES; b += 8) {
                    long v = eventsDirect.getLong(off + b);
                    pktA.putLong(b, v);
                    pktB.putLong(b, v);
                }
                pktB.put(39, (byte) 'B');

                // Inject realistic 2% Line-A drops + 0.1% Dual-Line drops (every 1000th pkt)
                boolean dropA = (i % 50 == 17) || (i % 1000 == 500);
                boolean dropB = (i % 1000 == 500);

                if (!dropA) {
                    pktA.position(0).limit(ItchWireCodec.PACKET_BYTES);
                    txA.sendPacket(pktA);
                }
                if (!dropB) {
                    pktB.position(0).limit(ItchWireCodec.PACKET_BYTES);
                    txB.sendPacket(pktB);
                }
                // Micro-pace burst to prevent OS loopback socket buffer overflow
                if ((i & 3) == 3) {
                    long wait = System.nanoTime() + 40_000L;
                    while (System.nanoTime() < wait) Thread.onSpinWait();
                }
            }
            doneFeeding.set(true);
            arbThread.join();
            consumerThread.join();
            long uEnd = System.nanoTime();
            long gcAbAfter = HdrLatencyTracker.totalGcCount();

            double uSec = (uEnd - uStart) / 1e9;
            System.out.printf("%n[2] Live Dual-Line UDP A/B Arbitrator + TCP Gap Recovery -> SPSC -> OrderBook (%d/%d delivered):%n",
                    arbitrator.deliveredInOrder(), udpEvents);
            System.out.printf("  Line-A Wins   : %,d | Line-B Failovers: %,d | Duplicates Dropped: %,d | TCP Recovered: %,d%n",
                    arbitrator.lineAWins(), arbitrator.lineBWins(),
                    arbitrator.duplicatesDropped(), arbitrator.tcpPacketsRecovered());
            System.out.printf("  Throughput    : %.2f K pkts/sec | Trades: %,d | GC Pauses: %d%n",
                    (udpEvents / uSec) / 1e3, abBook.totalTrades(), (gcAbAfter - gcAbBefore));
            wireTracker.printReport("End-to-End Wire-to-Book Latency");
        }
    }
}
