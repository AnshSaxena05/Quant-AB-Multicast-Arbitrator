package com.quant.hft.feed;

import com.quant.hft.ipc.OffHeapSpscRingBuffer;
import com.quant.hft.net.TcpRecoveryClient;
import com.quant.hft.net.UdpFeedTransport;
import com.quant.hft.protocol.ItchWireCodec;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * Dual-Line A/B UDP Market Data Arbitrator (First-Packet-Wins Deduplication +
 * Out-of-Order Reorder Ring + TCP Retransmission Gap Recovery).
 *
 * Races Line A and Line B UDP sockets in a zero-allocation busy-poll loop:
 * - If Line A drops a packet, Line B fills it seamlessly with zero gap.
 * - If BOTH Line A and Line B drop a sequence, buffers future packets in an
 *   off-heap reorder window and triggers TCP recovery for [expectedSeq, gapEnd].
 * - Emits strictly in-order, deduplicated 40-byte ITCH frames into an
 *   OffHeapSpscRingBuffer for downstream consumption by the OrderBook engine.
 */
public final class AbFeedArbitrator {

    private static final int REORDER_WINDOW = 2048;

    private final UdpFeedTransport lineA;
    private final UdpFeedTransport lineB;
    private final TcpRecoveryClient recoveryClient;
    private final OffHeapSpscRingBuffer outputRing;

    private final ByteBuffer pollBuf = ByteBuffer.allocateDirect(ItchWireCodec.PACKET_BYTES)
                                                 .order(ByteOrder.BIG_ENDIAN);
    private final ByteBuffer reorderBuf = ByteBuffer.allocateDirect(REORDER_WINDOW * ItchWireCodec.PACKET_BYTES)
                                                    .order(ByteOrder.BIG_ENDIAN);
    private final long[] slotSeq = new long[REORDER_WINDOW];

    private long nextExpectedSeq = 1L;
    private long lineAWins = 0L;
    private long lineBWins = 0L;
    private long duplicatesDropped = 0L;
    private long tcpPacketsRecovered = 0L;
    private long deliveredInOrder = 0L;

    public AbFeedArbitrator(
            UdpFeedTransport lineA,
            UdpFeedTransport lineB,
            TcpRecoveryClient recoveryClient,
            OffHeapSpscRingBuffer outputRing) {
        this.lineA = lineA;
        this.lineB = lineB;
        this.recoveryClient = recoveryClient;
        this.outputRing = outputRing;
        Arrays.fill(slotSeq, -1L);
    }

    public void pollOnce() throws IOException {
        for (int i = 0; i < 64 && lineA.pollPacket(pollBuf); i++) {
            handlePacket(pollBuf, true);
        }
        for (int i = 0; i < 64 && lineB.pollPacket(pollBuf); i++) {
            handlePacket(pollBuf, false);
        }
    }

    public void recoverOutstandingGaps(long targetMaxSeq) throws IOException {
        while (nextExpectedSeq <= targetMaxSeq) {
            int slot = (int) (nextExpectedSeq % REORDER_WINDOW);
            if (slotSeq[slot] == nextExpectedSeq) {
                flushBuffered();
                continue;
            }
            // Find end of missing gap
            long gapEnd = nextExpectedSeq;
            while (gapEnd < targetMaxSeq) {
                int nextSlot = (int) ((gapEnd + 1) % REORDER_WINDOW);
                if (slotSeq[nextSlot] == gapEnd + 1) break;
                gapEnd++;
                if ((gapEnd - nextExpectedSeq) >= 64) break;
            }
            if (recoveryClient != null) {
                int rec = recoveryClient.recoverRange(nextExpectedSeq, gapEnd, reorderBuf, REORDER_WINDOW);
                for (int i = 0; i < rec; i++) {
                    long s = nextExpectedSeq + i;
                    slotSeq[(int) (s % REORDER_WINDOW)] = s;
                }
                tcpPacketsRecovered += rec;
            }
            flushBuffered();
            if (slotSeq[slot] != nextExpectedSeq) {
                break; // Unrecoverable in test
            }
        }
    }

    private void handlePacket(ByteBuffer pkt, boolean fromLineA) throws IOException {
        long seq = ItchWireCodec.seqNum(pkt, 0);
        if (seq < nextExpectedSeq) {
            duplicatesDropped++;
            return;
        }
        if (seq == nextExpectedSeq) {
            while (!outputRing.tryPushFrom(pkt, 0)) {
                Thread.onSpinWait();
            }
            if (fromLineA) lineAWins++; else lineBWins++;
            deliveredInOrder++;
            nextExpectedSeq++;
            flushBuffered();
            return;
        }

        // Future out-of-order packet: stage in reorder ring if not already received
        long ahead = seq - nextExpectedSeq;
        if (ahead >= REORDER_WINDOW && recoveryClient != null) {
            recoverOutstandingGaps(seq - 1);
        }
        int slot = (int) (seq % REORDER_WINDOW);
        if (slotSeq[slot] == seq) {
            duplicatesDropped++;
            return;
        }
        int dstOff = slot * ItchWireCodec.PACKET_BYTES;
        for (int i = 0; i < ItchWireCodec.PACKET_BYTES; i += 8) {
            reorderBuf.putLong(dstOff + i, pkt.getLong(i));
        }
        slotSeq[slot] = seq;
        if (fromLineA) lineAWins++; else lineBWins++;
    }

    private void flushBuffered() {
        while (true) {
            int slot = (int) (nextExpectedSeq % REORDER_WINDOW);
            if (slotSeq[slot] != nextExpectedSeq) {
                break;
            }
            int off = slot * ItchWireCodec.PACKET_BYTES;
            while (!outputRing.tryPushFrom(reorderBuf, off)) {
                Thread.onSpinWait();
            }
            slotSeq[slot] = -1L;
            deliveredInOrder++;
            nextExpectedSeq++;
        }
    }

    public long nextExpectedSeq() { return nextExpectedSeq; }
    public long lineAWins() { return lineAWins; }
    public long lineBWins() { return lineBWins; }
    public long duplicatesDropped() { return duplicatesDropped; }
    public long tcpPacketsRecovered() { return tcpPacketsRecovered; }
    public long deliveredInOrder() { return deliveredInOrder; }
}
