package com.quant.hft.book;

import com.quant.hft.protocol.ItchWireCodec;

import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * Zero-GC Price-Time Priority Limit Order Book built purely with pre-allocated
 * primitive arrays and intrusive doubly-linked index lists (no per-order objects).
 */
public final class OffHeapOrderBook {

    private static final int NULL_IDX = -1;

    private final long minPrice;
    private final long maxPrice;
    private final int numLevels;

    // Flat price-tick ladder: head/tail order slot indices and aggregate quantities
    private final int[] bidHead;
    private final int[] bidTail;
    private final long[] bidLevelQty;

    private final int[] askHead;
    private final int[] askTail;
    private final long[] askLevelQty;

    // Pre-allocated SOA (Structure of Arrays) order arena
    private final int maxOrders;
    private final long[] orderId;
    private final long[] orderPrice;
    private final int[] orderQty;
    private final int[] orderFilled;
    private final byte[] orderSide;
    private final boolean[] orderActive;
    private final int[] prevIdx;
    private final int[] nextIdx;

    // Free-list stack + O(1) direct orderId -> arena slot map
    private final int[] freeStack;
    private int freeTop;
    private final int[] idToSlot;

    private int bestBidIdx = -1;
    private int bestAskIdx;

    private long totalTrades = 0L;
    private long totalVolume = 0L;
    private long activeOrders = 0L;

    public OffHeapOrderBook(long minPrice, long maxPrice, int maxOrders) {
        this.minPrice = minPrice;
        this.maxPrice = maxPrice;
        this.numLevels = (int) (maxPrice - minPrice + 1);
        this.maxOrders = maxOrders;
        this.bestAskIdx = numLevels;

        this.bidHead = new int[numLevels];
        this.bidTail = new int[numLevels];
        this.bidLevelQty = new long[numLevels];
        this.askHead = new int[numLevels];
        this.askTail = new int[numLevels];
        this.askLevelQty = new long[numLevels];
        Arrays.fill(bidHead, NULL_IDX);
        Arrays.fill(bidTail, NULL_IDX);
        Arrays.fill(askHead, NULL_IDX);
        Arrays.fill(askTail, NULL_IDX);

        this.orderId = new long[maxOrders];
        this.orderPrice = new long[maxOrders];
        this.orderQty = new int[maxOrders];
        this.orderFilled = new int[maxOrders];
        this.orderSide = new byte[maxOrders];
        this.orderActive = new boolean[maxOrders];
        this.prevIdx = new int[maxOrders];
        this.nextIdx = new int[maxOrders];
        Arrays.fill(prevIdx, NULL_IDX);
        Arrays.fill(nextIdx, NULL_IDX);

        this.freeStack = new int[maxOrders];
        for (int i = 0; i < maxOrders; i++) {
            freeStack[i] = maxOrders - 1 - i;
        }
        this.freeTop = maxOrders;

        this.idToSlot = new int[maxOrders + 1];
        Arrays.fill(idToSlot, NULL_IDX);
    }

    public void processPacket(ByteBuffer buf, int offset) {
        byte msg = ItchWireCodec.msgType(buf, offset);
        long id  = ItchWireCodec.orderId(buf, offset);
        if (msg == ItchWireCodec.MSG_ADD) {
            addOrder(id,
                     ItchWireCodec.side(buf, offset),
                     ItchWireCodec.orderType(buf, offset),
                     ItchWireCodec.priceTicks(buf, offset),
                     ItchWireCodec.qty(buf, offset));
        } else if (msg == ItchWireCodec.MSG_CANCEL) {
            cancelOrder(id);
        } else if (msg == ItchWireCodec.MSG_MODIFY) {
            modifyOrder(id,
                        ItchWireCodec.priceTicks(buf, offset),
                        ItchWireCodec.qty(buf, offset));
        }
    }

    public int addOrder(long id, byte side, byte type, long price, int qty) {
        if (qty <= 0 || id <= 0 || id >= idToSlot.length) return 0;
        if (type != ItchWireCodec.TYPE_MARKET && (price < minPrice || price > maxPrice)) return 0;
        if (idToSlot[(int) id] != NULL_IDX) return 0;

        if (type == ItchWireCodec.TYPE_FOK && !canFillCompletely(side, price, qty)) {
            return 0;
        }

        int remaining = qty;
        int fills = 0;

        if (side == ItchWireCodec.SIDE_BUY) {
            int limitIdx = (type == ItchWireCodec.TYPE_MARKET) ? (numLevels - 1) : (int) (price - minPrice);
            while (remaining > 0 && bestAskIdx < numLevels && bestAskIdx <= limitIdx) {
                int resting = askHead[bestAskIdx];
                while (resting != NULL_IDX && remaining > 0) {
                    int next = nextIdx[resting];
                    int restingRem = orderQty[resting] - orderFilled[resting];
                    int matchQty = Math.min(remaining, restingRem);

                    orderFilled[resting] += matchQty;
                    askLevelQty[bestAskIdx] -= matchQty;
                    remaining -= matchQty;
                    fills++;
                    totalTrades++;
                    totalVolume += matchQty;

                    if (orderQty[resting] == orderFilled[resting]) {
                        unlinkAsk(bestAskIdx, resting);
                        releaseSlot(resting);
                    }
                    resting = next;
                }
                if (askHead[bestAskIdx] == NULL_IDX) {
                    advanceBestAsk();
                }
            }
        } else {
            int limitIdx = (type == ItchWireCodec.TYPE_MARKET) ? 0 : (int) (price - minPrice);
            while (remaining > 0 && bestBidIdx >= 0 && bestBidIdx >= limitIdx) {
                int resting = bidHead[bestBidIdx];
                while (resting != NULL_IDX && remaining > 0) {
                    int next = nextIdx[resting];
                    int restingRem = orderQty[resting] - orderFilled[resting];
                    int matchQty = Math.min(remaining, restingRem);

                    orderFilled[resting] += matchQty;
                    bidLevelQty[bestBidIdx] -= matchQty;
                    remaining -= matchQty;
                    fills++;
                    totalTrades++;
                    totalVolume += matchQty;

                    if (orderQty[resting] == orderFilled[resting]) {
                        unlinkBid(bestBidIdx, resting);
                        releaseSlot(resting);
                    }
                    resting = next;
                }
                if (bidHead[bestBidIdx] == NULL_IDX) {
                    advanceBestBid();
                }
            }
        }

        if (remaining > 0 && type == ItchWireCodec.TYPE_LIMIT) {
            int slot = acquireSlot();
            if (slot == NULL_IDX) return fills;

            orderId[slot] = id;
            orderPrice[slot] = price;
            orderQty[slot] = qty;
            orderFilled[slot] = qty - remaining;
            orderSide[slot] = side;
            orderActive[slot] = true;
            idToSlot[(int) id] = slot;

            int idx = (int) (price - minPrice);
            if (side == ItchWireCodec.SIDE_BUY) {
                pushBackBid(idx, slot, remaining);
                if (idx > bestBidIdx) bestBidIdx = idx;
            } else {
                pushBackAsk(idx, slot, remaining);
                if (idx < bestAskIdx) bestAskIdx = idx;
            }
        }
        return fills;
    }

    public boolean cancelOrder(long id) {
        if (id <= 0 || id >= idToSlot.length) return false;
        int slot = idToSlot[(int) id];
        if (slot == NULL_IDX || !orderActive[slot]) return false;

        int idx = (int) (orderPrice[slot] - minPrice);
        int rem = orderQty[slot] - orderFilled[slot];
        if (orderSide[slot] == ItchWireCodec.SIDE_BUY) {
            unlinkBid(idx, slot);
            bidLevelQty[idx] -= rem;
            if (bidHead[idx] == NULL_IDX && idx == bestBidIdx) advanceBestBid();
        } else {
            unlinkAsk(idx, slot);
            askLevelQty[idx] -= rem;
            if (askHead[idx] == NULL_IDX && idx == bestAskIdx) advanceBestAsk();
        }
        releaseSlot(slot);
        return true;
    }

    public boolean modifyOrder(long id, long newPrice, int newQty) {
        if (id <= 0 || id >= idToSlot.length || newQty <= 0) return false;
        if (newPrice < minPrice || newPrice > maxPrice) return false;
        int slot = idToSlot[(int) id];
        if (slot == NULL_IDX || !orderActive[slot]) return false;

        int curRem = orderQty[slot] - orderFilled[slot];
        if (newPrice == orderPrice[slot] && newQty <= curRem) {
            int delta = curRem - newQty;
            orderQty[slot] -= delta;
            int idx = (int) (newPrice - minPrice);
            if (orderSide[slot] == ItchWireCodec.SIDE_BUY) bidLevelQty[idx] -= delta;
            else askLevelQty[idx] -= delta;
            return true;
        }
        byte side = orderSide[slot];
        cancelOrder(id);
        addOrder(id, side, ItchWireCodec.TYPE_LIMIT, newPrice, newQty);
        return true;
    }

    private int acquireSlot() {
        if (freeTop == 0) return NULL_IDX;
        activeOrders++;
        return freeStack[--freeTop];
    }

    private void releaseSlot(int slot) {
        idToSlot[(int) orderId[slot]] = NULL_IDX;
        orderActive[slot] = false;
        prevIdx[slot] = NULL_IDX;
        nextIdx[slot] = NULL_IDX;
        freeStack[freeTop++] = slot;
        activeOrders--;
    }

    private void pushBackBid(int idx, int slot, int rem) {
        int t = bidTail[idx];
        prevIdx[slot] = t;
        nextIdx[slot] = NULL_IDX;
        if (t != NULL_IDX) nextIdx[t] = slot;
        else bidHead[idx] = slot;
        bidTail[idx] = slot;
        bidLevelQty[idx] += rem;
    }

    private void pushBackAsk(int idx, int slot, int rem) {
        int t = askTail[idx];
        prevIdx[slot] = t;
        nextIdx[slot] = NULL_IDX;
        if (t != NULL_IDX) nextIdx[t] = slot;
        else askHead[idx] = slot;
        askTail[idx] = slot;
        askLevelQty[idx] += rem;
    }

    private void unlinkBid(int idx, int slot) {
        int p = prevIdx[slot];
        int n = nextIdx[slot];
        if (p != NULL_IDX) nextIdx[p] = n; else bidHead[idx] = n;
        if (n != NULL_IDX) prevIdx[n] = p; else bidTail[idx] = p;
    }

    private void unlinkAsk(int idx, int slot) {
        int p = prevIdx[slot];
        int n = nextIdx[slot];
        if (p != NULL_IDX) nextIdx[p] = n; else askHead[idx] = n;
        if (n != NULL_IDX) prevIdx[n] = p; else askTail[idx] = p;
    }

    private void advanceBestBid() {
        while (bestBidIdx >= 0 && bidHead[bestBidIdx] == NULL_IDX) bestBidIdx--;
    }

    private void advanceBestAsk() {
        while (bestAskIdx < numLevels && askHead[bestAskIdx] == NULL_IDX) bestAskIdx++;
    }

    private boolean canFillCompletely(byte side, long price, int qty) {
        long avail = 0;
        int limitIdx = (int) (price - minPrice);
        if (side == ItchWireCodec.SIDE_BUY) {
            for (int i = bestAskIdx; i < numLevels && i <= limitIdx; i++) {
                avail += askLevelQty[i];
                if (avail >= qty) return true;
            }
        } else {
            for (int i = bestBidIdx; i >= 0 && i >= limitIdx; i--) {
                avail += bidLevelQty[i];
                if (avail >= qty) return true;
            }
        }
        return false;
    }

    public long bestBid() { return (bestBidIdx >= 0) ? (minPrice + bestBidIdx) : 0L; }
    public long bestAsk() { return (bestAskIdx < numLevels) ? (minPrice + bestAskIdx) : 0L; }
    public long bestBidQty() { return (bestBidIdx >= 0) ? bidLevelQty[bestBidIdx] : 0L; }
    public long bestAskQty() { return (bestAskIdx < numLevels) ? askLevelQty[bestAskIdx] : 0L; }
    public long totalTrades() { return totalTrades; }
    public long totalVolume() { return totalVolume; }
    public long activeOrders() { return activeOrders; }
}
