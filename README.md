# Java 17 Zero-GC A/B Multicast Market Data Arbitrator & Off-Heap Order Book Engine

A multi-file, OS- and networking-tuned **Java 17 Quantitative Developer / Core Infrastructure** project modeled after production exchange feed handlers and matching engines at **Hudson River Trading (HRT), Jane Street, and Optiver**:

- **Zero-GC Off-Heap Memory (`ItchWireCodec`, `OffHeapSpscRingBuffer`)**: Packed 40-byte big-endian binary ITCH wire framing stored in `ByteBuffer.allocateDirect()` off-heap memory, transported across threads via a **cache-line-padded lock-free SPSC ring buffer** using Java 17 `VarHandle` (`getAcquire` / `setRelease`) — **0 GC pauses across 1,000,000+ events**.
- **Dual-Line A/B UDP Market Data Arbitrator (`AbFeedArbitrator`, `UdpFeedTransport`)**: Races two independent non-blocking NIO `DatagramChannel` feeds (Line A & Line B) tuned with `SO_RCVBUF`/`SO_SNDBUF`, performs **first-packet-wins deduplication** by exchange sequence number, stages out-of-order frames in an off-heap reorder window (`REORDER_WINDOW = 2048`), and triggers **TCP Retransmission Gap Recovery** (`TcpRecoveryClient` / `TcpRecoveryServer`, `TCP_NODELAY`) when a sequence is dropped on *both* lines.
- **Zero-Allocation Price-Time Priority LOB (`OffHeapOrderBook`)**: Structure-of-Arrays (SOA) primitive arena + flat price-tick ladder + intrusive doubly-linked `int` index queues for O(1) cancel/modify and full `GTC`, `IOC`, `FOK`, and `Market` order semantics.

## Architecture

```text
  [Exchange Feed A (UDP)] ──┐
                            ├──▶ [AbFeedArbitrator (Line-A / Line-B Race + Dedup)]
  [Exchange Feed B (UDP)] ──┘              │
                                  (Dual-Drop Gap?) ──▶ [TcpRecoveryClient (TCP_NODELAY)]
                                           │
                                           ▼
                         [OffHeapSpscRingBuffer (VarHandle + Cache-Line Padded)]
                                           │
                                           ▼
                         [OffHeapOrderBook (SOA Primitive Arena, 0 GC Pauses)]
```

## Measured Benchmarks (OpenJDK 17 · Intel Xeon Platinum 8481C · `-Xms512m -Xmx512m -XX:+AlwaysPreTouch`)

| Benchmark Stage | Workload | Throughput | p50 | p99 | p99.9 | GC Pauses |
| --- | --- | --- | --- | --- | --- | --- |
| **Zero-GC Off-Heap OrderBook** | 1,000,000 ITCH events | **7.22 M ops/sec** | **77 ns** | **361 ns** | **704 ns** | **0** |
| **Live Dual-Line UDP A/B Arbitrator + TCP Recovery → SPSC → Book** | 10,000 pkts (2% A-drop, 0.1% dual-drop) | **5,685 A-wins / 4,305 B-failovers / 9 TCP recovered** | — | — | — | **0** |

## Build, Test & Benchmark

```bash
# Compile and run unit + live UDP A/B failover + TCP gap recovery tests
make test

# Run 1M-event Zero-GC OrderBook & live Dual-Line UDP A/B Arbitrator benchmark
make bench
```

## Multi-File Project Structure

- `src/main/java/com/quant/hft/protocol/ItchWireCodec.java` — 40-byte big-endian binary ITCH codec over direct `ByteBuffer`
- `src/main/java/com/quant/hft/ipc/OffHeapSpscRingBuffer.java` — Cache-line padded `VarHandle` acquire/release lock-free SPSC ring
- `src/main/java/com/quant/hft/net/UdpFeedTransport.java` — Non-blocking NIO `DatagramChannel` with `SO_RCVBUF`/`SO_SNDBUF` tuning
- `src/main/java/com/quant/hft/net/TcpRecoveryServer.java` — `TCP_NODELAY` exchange retransmission server
- `src/main/java/com/quant/hft/net/TcpRecoveryClient.java` — Synchronous TCP gap-recovery client
- `src/main/java/com/quant/hft/feed/AbFeedArbitrator.java` — First-packet-wins A/B feed arbitrator & reorder ring
- `src/main/java/com/quant/hft/book/OffHeapOrderBook.java` — SOA primitive-array Price-Time Priority Limit Order Book
- `src/main/java/com/quant/hft/telemetry/HdrLatencyTracker.java` — Nanosecond latency histogram & `GarbageCollectorMXBean` pause auditor
- `src/main/java/com/quant/hft/bench/TickToTradeBenchmark.java` — 1M-event + live A/B UDP/TCP benchmark harness
- `src/test/java/com/quant/hft/TestSuite.java` — Unit & integration test suite

## License

MIT — Ansh Saxena
