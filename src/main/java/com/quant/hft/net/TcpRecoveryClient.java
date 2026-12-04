package com.quant.hft.net;

import com.quant.hft.protocol.ItchWireCodec;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.SocketChannel;

/**
 * Synchronous TCP gap-recovery client used by the A/B Arbitrator when a sequence
 * gap persists beyond the out-of-order reorder window on both Line A and Line B.
 */
public final class TcpRecoveryClient {

    private final String host;
    private final int port;
    private final ByteBuffer reqBuf = ByteBuffer.allocateDirect(16).order(ByteOrder.BIG_ENDIAN);

    public TcpRecoveryClient(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public int recoverRange(long fromSeq, long toSeq, ByteBuffer dstRing, int slotStride) throws IOException {
        int recovered = 0;
        try (SocketChannel ch = SocketChannel.open()) {
            ch.setOption(StandardSocketOptions.TCP_NODELAY, true);
            ch.connect(new InetSocketAddress(host, port));

            reqBuf.clear();
            reqBuf.putLong(fromSeq);
            reqBuf.putLong(toSeq);
            reqBuf.flip();
            while (reqBuf.hasRemaining()) {
                ch.write(reqBuf);
            }

            long expectedCount = (toSeq - fromSeq) + 1;
            ByteBuffer pkt = ByteBuffer.allocateDirect(ItchWireCodec.PACKET_BYTES).order(ByteOrder.BIG_ENDIAN);
            for (long i = 0; i < expectedCount; i++) {
                pkt.clear();
                while (pkt.hasRemaining()) {
                    if (ch.read(pkt) < 0) return recovered;
                }
                pkt.flip();
                long seq = ItchWireCodec.seqNum(pkt, 0);
                int slot = (int) (seq % slotStride);
                int dstOff = slot * ItchWireCodec.PACKET_BYTES;
                for (int b = 0; b < ItchWireCodec.PACKET_BYTES; b += 8) {
                    dstRing.putLong(dstOff + b, pkt.getLong(b));
                }
                recovered++;
            }
        }
        return recovered;
    }
}
