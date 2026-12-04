package com.quant.hft.net;

import com.quant.hft.protocol.ItchWireCodec;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;

/**
 * Exchange TCP Retransmission / Gap-Recovery Server.
 * When both UDP Line A and Line B drop a sequence range [fromSeq, toSeq],
 * the arbitrator connects here (TCP_NODELAY) to replay exact missed 40B ITCH frames.
 */
public final class TcpRecoveryServer implements AutoCloseable {

    private final ServerSocketChannel serverChannel;
    private final ByteBuffer archiveDirect;
    private final long maxArchivedSeq;
    private final int port;
    private volatile boolean running = true;
    private Thread acceptThread;

    public TcpRecoveryServer(String host, int port, ByteBuffer archiveDirect, long maxArchivedSeq) throws IOException {
        this.archiveDirect = archiveDirect;
        this.maxArchivedSeq = maxArchivedSeq;
        this.serverChannel = ServerSocketChannel.open();
        this.serverChannel.setOption(StandardSocketOptions.SO_REUSEADDR, true);
        this.serverChannel.bind(new InetSocketAddress(host, port));
        this.port = ((InetSocketAddress) serverChannel.getLocalAddress()).getPort();
    }

    public void start() {
        acceptThread = new Thread(this::serveLoop, "tcp-gap-recovery-server");
        acceptThread.setDaemon(true);
        acceptThread.start();
    }

    private void serveLoop() {
        ByteBuffer reqBuf = ByteBuffer.allocateDirect(16).order(ByteOrder.BIG_ENDIAN);
        ByteBuffer respBuf = ByteBuffer.allocateDirect(ItchWireCodec.PACKET_BYTES).order(ByteOrder.BIG_ENDIAN);

        while (running) {
            try (SocketChannel client = serverChannel.accept()) {
                client.setOption(StandardSocketOptions.TCP_NODELAY, true);
                reqBuf.clear();
                while (reqBuf.hasRemaining()) {
                    if (client.read(reqBuf) < 0) break;
                }
                if (reqBuf.position() < 16) continue;
                reqBuf.flip();
                long fromSeq = reqBuf.getLong();
                long toSeq   = reqBuf.getLong();

                for (long seq = fromSeq; seq <= toSeq && seq <= maxArchivedSeq; seq++) {
                    if (seq < 1) continue;
                    int srcOffset = (int) ((seq - 1) * ItchWireCodec.PACKET_BYTES);
                    respBuf.clear();
                    for (int i = 0; i < ItchWireCodec.PACKET_BYTES; i += 8) {
                        respBuf.putLong(i, archiveDirect.getLong(srcOffset + i));
                    }
                    respBuf.position(0).limit(ItchWireCodec.PACKET_BYTES);
                    while (respBuf.hasRemaining()) {
                        client.write(respBuf);
                    }
                }
            } catch (IOException ignored) {
                if (!running) break;
            }
        }
    }

    public int port() {
        return port;
    }

    @Override
    public void close() throws IOException {
        running = false;
        serverChannel.close();
        if (acceptThread != null) {
            try {
                acceptThread.join(500);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
