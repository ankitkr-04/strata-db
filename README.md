<p align="center"><picture><source media="(max-width: 767px)" srcset="docs/assets/banner-phone.svg"><img src="docs/assets/banner.svg" width="100%" alt="StrataDB: An LSM-tree storage engine, built from the memory up. C++26, CMake, GoogleTest, Google Benchmark."></picture></p>

StrataDB is an embedded key-value storage engine, built from scratch in C++26. It follows the design behind LevelDB and RocksDB: writes go to a log and an in-memory table, and later move to sorted files on disk. I am building it from the bottom up, starting where mistakes are hardest to see: memory, concurrency and durability.

> **Status:** the memory, MemTable and log layers exist and are tested on their own. They are not joined into one database yet, so there is no `open`, `put` or `get` API and nothing is flushed to sorted files.

[What is built](#what-is-built) · [How it works](#how-it-works) · [Measured](#measured) · [Build and test](#build-and-test) · [Roadmap](#roadmap) · [Docs](#docs)

## Highlights

- **13.2 million inserts per second** into a lock-free skip list, on 4 threads of a dual-core laptop.
- **Readers never take a lock.** Epoch-based reclamation frees memory only when no thread can still be reading it.
- **A log that adapts to the disk.** At startup it checks the drive and settles on one block layout and one queue, so the write path does not decide again for every record.
- **Honest numbers.** My first allocator benchmark was wrong. I rebuilt it, and the [corrected result](#measured) is less flattering.
- **About 6,900 lines of engine code, with as much again in tests and benchmarks.**

## What is built

| Phase | Part | Status |
|---|---|---|
| 0 | Build, strict warnings, sanitizers, tests | Done |
| 1 | Configuration and epoch reclamation | Done |
| 2 | Arena, thread-local buffers, block pool | Done |
| 3 | Skip-list MemTable | Done; flush waits for phase 5 |
| 4 | Write-ahead log: staging, segments, reader | Working; `fsync` errors not handled yet |
| 5 | Sorted files (SSTables), block cache, `io_uring` | Planned |
| 6 | Compaction | Planned |
| 7 | Public API | Planned |
| 8 to 10 | Telemetry, command-line tools, crash testing | Planned |

## How it works

```mermaid
flowchart LR
    W[Writer threads] --> T["TLAB<br/>per thread"]
    T -->|refill| A["Arena<br/>one mmap region"]
    T --> M["Skip-list MemTable"]
    W --> B["WAL staging<br/>per-thread blocks"]
    B --> Q["Lock-free queue"]
    Q --> F["Flusher thread"]
    F --> D[("Log segments")]
    M -.->|planned| S[("SSTables")]
    E["Epoch manager"] -.->|frees memory safely| M
```

### Memory: Arena and TLAB

The **Arena** maps one large region and hands out space by moving a shared cursor. It can use huge pages and NUMA placement, and it frees everything at once by resetting the cursor.

A shared cursor is lock-free but not scalable: every thread fights over the same cache line. So each thread gets a **TLAB**, a private block it can slice without touching shared state. In the benchmark that cut atomic operations from 2.79 per allocation to fewer than 0.0001.

[Arena](docs/architecture/03-memory-arena.md) · [TLAB](docs/architecture/04-thread-local-allocation.md)

### MemTable: a lock-free skip list

```mermaid
flowchart LR
    H["Header, 16 B<br/>lengths, height, 7-byte key prefix"] --> T["Tower<br/>atomic next pointers"]
    T --> K["Key + 8-byte trailer<br/>56-bit sequence, 8-bit type"]
    K --> V[Value]
```

- Each node is **one contiguous allocation**. The key prefix sits in the header, so most comparisons never leave the first cache line.
- Keys sort ascending and versions descending, so the **newest version is found first**. Deletes are ordinary entries of type "deletion".
- A node is linked level by level with compare-and-swap. Readers see either the finished node or no node.
- `put` can answer `FlushNeeded` or `StallNeeded`, so a caller can slow down before memory runs out.

[MemTable](docs/architecture/05-skiplist-memtable.md) · [Node layout](docs/architecture/06-skiplist-node.md)

### Safe memory: epochs

Lock-free readers create a problem: when may a removed object be freed? Each reader announces the epoch it entered, and a retired object is destroyed only once every active reader is newer. Retired pointers wait in a fixed 168-slot buffer per thread, so the common path never allocates.

[Epoch reclamation](docs/architecture/01-epoch-reclamation.md)

### Durability: the write-ahead log

Writers fill blocks in their own memory and pass finished blocks through a lock-free queue to one flusher thread, the only one that writes the file. Segments are created ahead of time, so a writer does not wait for the file system to allocate space.

| Drive | Block layout | Checksum |
|---|---|---|
| SSD | `GammaBlock`, 4 or 16 KB | One XXH3-128 hash over the block |
| Hard disk | `DeltaBlock` | CRC32C at the end of every 4 KB sector |

The queue is chosen the same way: a shared queue with a sleeping flusher by default, or one mailbox per writer with a busy-polling flusher when a core is reserved for it. The reader replays segments in order and stops at the first torn or damaged block.

[Staging](docs/architecture/07-wal-staging.md) · [Concurrency](docs/architecture/09-wal-concurrency.md) · [I/O engine](docs/architecture/08-io-engine-physics.md) · [Why segments](docs/decisions/ADR-001-wal-segment-pool.md)

## Measured

Intel i3-8130U (2 cores, 4 threads), 8 GB DDR4, Arch Linux, Google Benchmark, Release build, April and May 2026.

**MemTable** (24-byte keys, 128-byte values)

| Operation | 1 thread | 4 threads |
|---|---|---|
| Insert | 5.1M/s | 13.2M/s |
| Get | 106M/s | 316M/s |
| 80% reads, 20% writes | | 4.4M/s, p99 37 µs |

**Allocation** (128-byte nodes, 4 threads)

| Allocator | Rate |
|---|---|
| `malloc` | 2.37M/s |
| Arena, shared cursor | 0.76M/s |
| Arena with TLAB | 2.00M/s |

**Freeing one million nodes:** 4.6M/s with `delete`, 22.2M/s by resetting the Arena.

The allocator does **not** beat `malloc` at allocating. TLAB wins back most of what the shared cursor loses, and the real gain is freeing everything at once. My first benchmark claimed far more, because the compiler had removed the work being measured. [The full story](https://medium.com/@ak0182274/why-my-lock-free-arena-was-slower-than-new-and-how-tlab-fixed-it-5b86fed4c766).

## Build and test

Needs Linux, CMake, a compiler with C++26 support, and `libnuma`. GoogleTest and Google Benchmark are downloaded during the build.

```sh
git clone https://github.com/ankitkr-04/strata-db.git
cd strata-db
./scripts/test.sh
```

| Task | Command |
|---|---|
| Race detection | `./scripts/test.sh --tsan` |
| Memory errors, undefined behaviour | `./scripts/test.sh --asan`, `--ubsan` |
| One group of tests | `./scripts/test.sh --filter '*SkipList*'` |
| All benchmarks | `./scripts/bench.sh` |
| One benchmark with a flame graph | `./scripts/bench.sh --target memtable --flamegraph` |

There are 162 tests. The concurrent ones run more threads than the machine has cores, to force unlucky timing.

Using the MemTable directly, given a `MemoryConfig` and a `MemTableConfig`:

```cpp
auto arena = stratadb::memory::Arena::create(memory_config).value();
stratadb::memory::TLAB tlab{arena};   // one per writer thread
stratadb::memtable::SkipListMemTable table{arena, memtable_config};

auto result = table.put("user:42", "Ankit", tlab);
auto value  = table.get("user:42");   // std::optional<std::string_view>
```

## Project layout

```
include/stratadb, src
├── memory/    arena, TLAB, block pool, epochs
├── memtable/  skip list and node layout
├── wal/       blocks, queues, segments, flusher, reader
├── io/        POSIX I/O engine
├── config/    configuration and validation
└── platform/  CPU, NUMA and disk detection
tests/, benchmarks/, docs/
```

## Roadmap

1. Handle `fsync` failure in the flusher, so data is never reported durable when it is not
2. Join the log and the MemTable, with replay on startup
3. SSTables, and flushing to them
4. Kill-and-recover tests
5. Compaction, then a public API

## Docs

**Design:** [all architecture documents](docs/architecture) · [benchmark guide](docs/performance/README.md) · [developer workflow](docs/internals/developer-workflow.md)

**Articles:** [memory safety](https://medium.com/@ak0182274/before-the-skiplist-building-the-memory-safety-foundation-for-a-c-26-storage-engine-e187caa4a04a) · [arena and TLAB](https://medium.com/@ak0182274/why-my-lock-free-arena-was-slower-than-new-and-how-tlab-fixed-it-5b86fed4c766) · [skip list](https://medium.com/@ak0182274/hitting-13-million-writes-sec-engineering-a-lock-free-skiplist-in-c-26-4ec47bcb6c93)
