package com.quant.hft.ipc;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Zero-GC, Cache-Line Padded Lock-Free Single-Producer Single-Consumer (SPSC)
 * Off-Heap Ring Buffer using Java 17 VarHandle acquire/release memory semantics.
 *
 * Each slot holds a fixed-size 40-byte ITCH binary message in a single contiguous
 * ByteBuffer.allocateDirect() region, eliminating heap allocations and GC pressure.
 */
public final class OffHeapSpscRingBuffer {

    // Pad head and tail across separate 64-byte cache lines to eliminate false sharing
    @SuppressWarnings("unused")
    private long p01, p02, p03, p04, p05, p06, p07;
    private volatile long tail = 0L;
    @SuppressWarnings("unused")
    private long p11, p12, p13, p14, p15, p16, p17;
    private long cachedHead = 0L;
    @SuppressWarnings("unused")
    private long p21, p22, p23, p24, p25, p26, p27;

    private volatile long head = 0L;
    @SuppressWarnings("unused")
    private long p31, p32, p33, p34, p35, p36, p37;
    private long cachedTail = 0L;
    @SuppressWarnings("unused")
    private long p41, p42, p43, p44, p45, p46, p47;

    private static final VarHandle HEAD_VH;
    private static final VarHandle TAIL_VH;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            HEAD_VH = lookup.findVarHandle(OffHeapSpscRingBuffer.class, "head", long.class);
            TAIL_VH = lookup.findVarHandle(OffHeapSpscRingBuffer.class, "tail", long.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final int capacity;
    private final int mask;
    private final int slotBytes;
    private final ByteBuffer directRing;

    public OffHeapSpscRingBuffer(int capacityPowerOfTwo, int slotBytes) {
        if (capacityPowerOfTwo < 2 || (capacityPowerOfTwo & (capacityPowerOfTwo - 1)) != 0) {
            throw new IllegalArgumentException("Capacity must be power of two >= 2");
        }
        this.capacity = capacityPowerOfTwo;
        this.mask = capacityPowerOfTwo - 1;
        this.slotBytes = slotBytes;
        this.directRing = ByteBuffer.allocateDirect(capacityPowerOfTwo * slotBytes)
                                    .order(ByteOrder.BIG_ENDIAN);
    }

    public boolean tryPushFrom(ByteBuffer src, int srcOffset) {
        final long currentTail = (long) TAIL_VH.get(this);
        if (currentTail - cachedHead >= capacity) {
            cachedHead = (long) HEAD_VH.getAcquire(this);
            if (currentTail - cachedHead >= capacity) {
                return false; // Ring full
            }
        }
        final int slotOffset = ((int) (currentTail & mask)) * slotBytes;
        for (int i = 0; i < slotBytes; i += 8) {
            directRing.putLong(slotOffset + i, src.getLong(srcOffset + i));
        }
        TAIL_VH.setRelease(this, currentTail + 1L);
        return true;
    }

    public boolean tryPopTo(ByteBuffer dst, int dstOffset) {
        final long currentHead = (long) HEAD_VH.get(this);
        if (currentHead >= cachedTail) {
            cachedTail = (long) TAIL_VH.getAcquire(this);
            if (currentHead >= cachedTail) {
                return false; // Ring empty
            }
        }
        final int slotOffset = ((int) (currentHead & mask)) * slotBytes;
        for (int i = 0; i < slotBytes; i += 8) {
            dst.putLong(dstOffset + i, directRing.getLong(slotOffset + i));
        }
        HEAD_VH.setRelease(this, currentHead + 1L);
        return true;
    }

    public boolean isEmpty() {
        return (long) HEAD_VH.getAcquire(this) == (long) TAIL_VH.getAcquire(this);
    }

    public int capacity() {
        return capacity;
    }
}
