package com.quant.hft;

import com.quant.hft.book.OffHeapOrderBook;
import com.quant.hft.feed.AbFeedArbitrator;
import com.quant.hft.ipc.OffHeapSpscRingBuffer;
import com.quant.hft.net.TcpRecoveryClient;
import com.quant.hft.net.TcpRecoveryServer;
import com.quant.hft.net.UdpFeedTransport;
import com.quant.hft.protocol.ItchWireCodec;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

public final class TestSuite {

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError("Assertion failed: " + msg);
    }

    private static void testOrderBookSemantics() {
        OffHeapOrderBook book = new OffHeapOrderBook(9000, 11000, 1000);
        book.addOrder(1, ItchWireCodec.SIDE_SELL, ItchWireCodec.TYPE_LIMIT, 10005, 10);
        book.addOrder(2, ItchWireCodec.SIDE_SELL, ItchWireCodec.TYPE_LIMIT, 10005, 20);
        book.addOrder(3, ItchWireCodec.SIDE_SELL, ItchWireCodec.TYPE_LIMIT, 10006, 15);

        check(book.bestAsk() == 10005, "bestAsk 10005");
        check(book.bestAskQty() == 30, "bestAskQty 30");

        int fills = book.addOrder(4, ItchWireCodec.SIDE_BUY, ItchWireCodec.TYPE_LIMIT, 10006, 35);
        check(fills == 3, "3 fills");
        check(book.bestAsk() == 10006 && book.bestAskQty() == 10, "remaining ask 10 @ 10006");

        // FOK reject vs accept
        check(book.addOrder(5, ItchWireCodec.SIDE_BUY, ItchWireCodec.TYPE_FOK, 10006, 15) == 0, "FOK reject");
        check(book.addOrder(6, ItchWireCodec.SIDE_BUY, ItchWireCodec.TYPE_FOK, 10006, 10) == 1, "FOK accept");
        check(book.activeOrders() == 0, "book empty");

        // Cancel & Modify
        book.addOrder(7, ItchWireCodec.SIDE_BUY, ItchWireCodec.TYPE_LIMIT, 9990, 40);
        check(book.modifyOrder(7, 9990, 25), "modify down");
        check(book.bestBidQty() == 25, "bid qty 25");
        check(book.cancelOrder(7), "cancel");
        check(book.activeOrders() == 0, "active 0");
        System.out.println("[PASS] testOrderBookSemantics");
    }

    private static void testAbArbitratorAndTcpRecovery() throws Exception {
        final int n = 100;
        ByteBuffer archive = ByteBuffer.allocateDirect(n * ItchWireCodec.PACKET_BYTES).order(ByteOrder.BIG_ENDIAN);
        for (int i = 0; i < n; i++) {
            ItchWireCodec.encode(archive, i * ItchWireCodec.PACKET_BYTES, i + 1L, i + 1L,
                    10000L + (i % 5), System.nanoTime(), 10,
                    ItchWireCodec.MSG_ADD, (i % 2 == 0) ? ItchWireCodec.SIDE_BUY : ItchWireCodec.SIDE_SELL,
                    ItchWireCodec.TYPE_LIMIT, (byte) 'A');
        }

        OffHeapSpscRingBuffer ring = new OffHeapSpscRingBuffer(256, ItchWireCodec.PACKET_BYTES);
        try (TcpRecoveryServer tcp = new TcpRecoveryServer("127.0.0.1", 0, archive, n);
             UdpFeedTransport rxA = UdpFeedTransport.bindReceiver("127.0.0.1", 0, 1024 * 1024);
             UdpFeedTransport rxB = UdpFeedTransport.bindReceiver("127.0.0.1", 0, 1024 * 1024);
             UdpFeedTransport txA = UdpFeedTransport.connectSender("127.0.0.1", rxA.boundPort(), 1024 * 1024);
             UdpFeedTransport txB = UdpFeedTransport.connectSender("127.0.0.1", rxB.boundPort(), 1024 * 1024)) {

            tcp.start();
            AbFeedArbitrator arb = new AbFeedArbitrator(rxA, rxB, new TcpRecoveryClient("127.0.0.1", tcp.port()), ring);

            ByteBuffer pA = ByteBuffer.allocateDirect(ItchWireCodec.PACKET_BYTES).order(ByteOrder.BIG_ENDIAN);
            ByteBuffer pB = ByteBuffer.allocateDirect(ItchWireCodec.PACKET_BYTES).order(ByteOrder.BIG_ENDIAN);
            for (int i = 0; i < n; i++) {
                int off = i * ItchWireCodec.PACKET_BYTES;
                for (int b = 0; b < ItchWireCodec.PACKET_BYTES; b += 8) {
                    long v = archive.getLong(off + b);
                    pA.putLong(b, v);
                    pB.putLong(b, v);
                }
                boolean dropA = (i % 4 == 0) || (i == 21);
                boolean dropB = (i == 20 || i == 21); // Dual drop -> must trigger TCP recovery!
                if (!dropA) { pA.position(0).limit(40); txA.sendPacket(pA); }
                if (!dropB) { pB.position(0).limit(40); txB.sendPacket(pB); }
                arb.pollOnce();
            }
            for (int t = 0; t < 200; t++) arb.pollOnce();
            arb.recoverOutstandingGaps(n);

            check(arb.deliveredInOrder() == n, "all 100 delivered in order, got " + arb.deliveredInOrder());
            check(arb.tcpPacketsRecovered() == 2, "exactly 2 dual-dropped pkts recovered via TCP, got " + arb.tcpPacketsRecovered());

            ByteBuffer out = ByteBuffer.allocateDirect(40).order(ByteOrder.BIG_ENDIAN);
            for (long seq = 1; seq <= n; seq++) {
                check(ring.tryPopTo(out, 0), "pop seq " + seq);
                check(ItchWireCodec.seqNum(out, 0) == seq, "strict monotonic order");
            }
            System.out.println("[PASS] testAbArbitratorAndTcpRecovery (TCP recovered=" + arb.tcpPacketsRecovered() + ")");
        }
    }

    public static void main(String[] args) throws Exception {
        testOrderBookSemantics();
        testAbArbitratorAndTcpRecovery();
        System.out.println("All Java 17 HFT A/B Multicast Arbitrator tests passed!");
    }
}
