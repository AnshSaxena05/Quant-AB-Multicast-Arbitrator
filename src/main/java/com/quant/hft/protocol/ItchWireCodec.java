package com.quant.hft.protocol;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Packed 40-byte big-endian binary wire protocol modeled after NASDAQ ITCH / OUCH.
 * Encodes and decodes directly into off-heap ByteBuffers with zero heap allocation.
 *
 * Layout (40 bytes):
 *   [0..7]   uint64 seqNum
 *   [8..15]  uint64 orderId
 *   [16..23] int64  priceTicks (fixed-point, e.g. 1 tick = $0.01)
 *   [24..31] uint64 sendTimestampNs
 *   [32..35] uint32 qty
 *   [36]     uint8  msgType ('A'=Add, 'X'=Cancel, 'M'=Modify)
 *   [37]     uint8  side    ('B'=Buy, 'S'=Sell)
 *   [38]     uint8  orderType (0=Limit, 1=IOC, 2=FOK, 3=Market)
 *   [39]     uint8  feedLine  ('A' or 'B', diagnostic tag)
 */
public final class ItchWireCodec {

    public static final int PACKET_BYTES = 40;

    public static final byte MSG_ADD    = (byte) 'A';
    public static final byte MSG_CANCEL = (byte) 'X';
    public static final byte MSG_MODIFY = (byte) 'M';

    public static final byte SIDE_BUY   = (byte) 'B';
    public static final byte SIDE_SELL  = (byte) 'S';

    public static final byte TYPE_LIMIT  = 0;
    public static final byte TYPE_IOC    = 1;
    public static final byte TYPE_FOK    = 2;
    public static final byte TYPE_MARKET = 3;

    private ItchWireCodec() {}

    public static void encode(
            ByteBuffer buf,
            int offset,
            long seqNum,
            long orderId,
            long priceTicks,
            long sendTimestampNs,
            int qty,
            byte msgType,
            byte side,
            byte orderType,
            byte feedLine) {
        buf.order(ByteOrder.BIG_ENDIAN);
        buf.putLong(offset,      seqNum);
        buf.putLong(offset + 8,  orderId);
        buf.putLong(offset + 16, priceTicks);
        buf.putLong(offset + 24, sendTimestampNs);
        buf.putInt(offset + 32,  qty);
        buf.put(offset + 36,     msgType);
        buf.put(offset + 37,     side);
        buf.put(offset + 38,     orderType);
        buf.put(offset + 39,     feedLine);
    }

    public static long seqNum(ByteBuffer buf, int offset) {
        return buf.getLong(offset);
    }

    public static long orderId(ByteBuffer buf, int offset) {
        return buf.getLong(offset + 8);
    }

    public static long priceTicks(ByteBuffer buf, int offset) {
        return buf.getLong(offset + 16);
    }

    public static long sendTimestampNs(ByteBuffer buf, int offset) {
        return buf.getLong(offset + 24);
    }

    public static int qty(ByteBuffer buf, int offset) {
        return buf.getInt(offset + 32);
    }

    public static byte msgType(ByteBuffer buf, int offset) {
        return buf.get(offset + 36);
    }

    public static byte side(ByteBuffer buf, int offset) {
        return buf.get(offset + 37);
    }

    public static byte orderType(ByteBuffer buf, int offset) {
        return buf.get(offset + 38);
    }

    public static byte feedLine(ByteBuffer buf, int offset) {
        return buf.get(offset + 39);
    }
}
