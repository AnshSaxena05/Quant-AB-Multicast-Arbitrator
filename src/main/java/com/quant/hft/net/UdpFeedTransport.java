package com.quant.hft.net;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;

/**
 * Low-latency non-blocking NIO DatagramChannel wrapper tuned with large OS
 * SO_RCVBUF / SO_SNDBUF kernel buffers for zero-sleep busy-poll market data loops.
 */
public final class UdpFeedTransport implements AutoCloseable {

    private final DatagramChannel channel;
    private final int boundPort;

    private UdpFeedTransport(DatagramChannel channel, int boundPort) {
        this.channel = channel;
        this.boundPort = boundPort;
    }

    public static UdpFeedTransport bindReceiver(String host, int port, int rcvBufBytes) throws IOException {
        DatagramChannel ch = DatagramChannel.open();
        ch.configureBlocking(false);
        ch.setOption(StandardSocketOptions.SO_REUSEADDR, true);
        ch.setOption(StandardSocketOptions.SO_RCVBUF, rcvBufBytes);
        ch.bind(new InetSocketAddress(host, port));
        int actualPort = ((InetSocketAddress) ch.getLocalAddress()).getPort();
        return new UdpFeedTransport(ch, actualPort);
    }

    public static UdpFeedTransport connectSender(String host, int port, int sndBufBytes) throws IOException {
        DatagramChannel ch = DatagramChannel.open();
        ch.configureBlocking(false);
        ch.setOption(StandardSocketOptions.SO_SNDBUF, sndBufBytes);
        ch.connect(new InetSocketAddress(host, port));
        return new UdpFeedTransport(ch, 0);
    }

    public int sendPacket(ByteBuffer directBuf) throws IOException {
        return channel.write(directBuf);
    }

    public boolean pollPacket(ByteBuffer directBuf) throws IOException {
        directBuf.clear();
        return channel.receive(directBuf) != null;
    }

    public int boundPort() {
        return boundPort;
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
