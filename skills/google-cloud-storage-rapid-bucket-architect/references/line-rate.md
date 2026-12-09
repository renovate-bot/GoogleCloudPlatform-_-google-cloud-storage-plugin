# Line-Rate Throughput Tuning on Rapid Bucket (Up to 200 Gbps)

*Empirically validated on a co-located `c4-standard-192` GCE VM (192 vCPUs, 200
Gbps `GVNIC` `TIER_1`, `8896` VPC MTU) across all 5 Rapid SDKs and 3 connectors.
Target throughput is **close to NIC line rate, modulo encapsulation overheads**
— hidden GCP network encapsulation layers consume wire bandwidth that does not
appear as NIC goodput to the guest kernel.*

## 1. Universal Line-Rate Principles

1.  **Size benchmarks for steady-state flow control:** On 100+ Gbps NICs, 1–2
    GiB transfers finish in `<0.5 s` before TCP/gRPC flow-control windows and
    subchannels ramp. Measure bulk throughput with **16+ GiB** transfers using
    reusable streaming buffers.
2.  **Stripe reads manually across 16–256 streams:** A single sequential stream
    caps at **~0.35–2.4 GB/s** across all stacks. Manually striping `16-64 MiB`
    byte ranges across multiple handles/clients outperforms built-in
    single-handle multi-stream readers by **5×–8×** and reaches **~20–22.5 GB/s
    (160–180 Gbps)** — close to 200 Gbps line rate modulo GCP encapsulation.
3.  **Shard writes across ≥64–128 parallel objects (use a dynamic shard
    queue):** Rapid enforces **1 active writer per object**, capping
    single-object writes at **~0.2–0.6 GB/s**. Partitioning bulk writes
    (checkpoints, Parquet/shard outputs) across 64–128 concurrent writers
    sustains **~19–20.5 GB/s (155–164 Gbps)** steady-state TX on 200 Gbps NICs —
    comparable to reads modulo durable replication-ack and encapsulation
    overhead. On fixed-size batches, use a **dynamic work-stealing queue of
    `128-256 MiB` shards** (~17 GB/s wall-clock) rather than static multi-GiB
    objects (13–14.5 GB/s wall-clock, where 1–2 slow tail streams delay the
    completion barrier).
4.  **Raise `ulimit -n 131072` and pre-warm data-plane streams:** Sharded
    DirectPath clients open many zonal backend sockets (default `ulimit -n 1024`
    causes `EMFILE` crashes). Warm each client/worker by opening a short
    `BidiReadObject` (or appendable `BidiWriteObject`) stream to the target
    bucket; metadata RPCs like `GetBucket` are served by a different frontend
    and do not warm the data-plane connection. Use a full linear stagger
    (`20 ms × worker_idx`) across large multi-process pools (64–128 procs) to
    avoid ~2 s cold xDS bootstraps and GCE ALTS handshaker thundering herds
    (`169.254.169.254:8080 GOAWAY [11] Buffers full`).
5.  **Skip synchronous `finalize()` on burst writes:** Leaving objects
    unfinalized on the hot path (finalizing asynchronously if needed) improves
    medium/large write throughput **1.5×–2.1×** and avoids `429` throttling
    above ~128 concurrent creates.
6.  **Keep hardware CRC32C enabled:** Disabling CRC32C saves only ~0–4% on
    C++/Go/Python (~8–11% on peak Java/Hadoop reads) — keep it on by default.
7.  **Pack small objects (`≤64 KiB`):** Packing tiny objects into `16 MiB+`
    appendable shards boosts reads **2×–6×** and writes **5×–139×** over tuned
    individual objects (up to 1,500×+ over naive).

## 2. Peak Throughput Matrix (`c4-standard-192`, 200 Gbps `TIER_1`, `8896` MTU)

Stack                          | Peak Read (Wall-Clock)                   | Peak Write (Wall-Clock)                        | 1-Obj Write Ceiling | Primary Scaling Lever
:----------------------------- | :--------------------------------------- | :--------------------------------------------- | :------------------ | :--------------------
**Go (`v1.71+`)**              | **22.48 GB/s** (179.9 Gbps, 1-proc)      | **16.86 GB/s** (134.9 Gbps, 1-proc queue)      | ~0.38–0.47 GB/s     | 1 `NewGRPCClient` + `Pool(128..256)` + tuned `grpc-go` windows + `192-256` separate MRD handles
**Java (`v2.79+`)**            | **21.95 GB/s** (175.6 Gbps)              | **16.85 GB/s** (134.8 Gbps, 4-JVM; 13.3 1-JVM) | ~0.55 GB/s          | 64 sharded `Storage` clients (or 4×16 JVMs) + 128–160 `BlobReadSession`s (1/thr) + GenZGC
**C++ (`v3.14+`)**             | **21.59 GB/s** (172.7 Gbps; 16.0 1-proc) | **16.99 GB/s** (135.9 Gbps, `P=64 × sh=2`)     | ~0.54–0.63 GB/s     | `P=32-64` procs (`sh=2` for writes) + `HTTP2_STREAM_LOOKAHEAD=64 MiB` + `128-256` `ObjectDescriptor`s
**`gcsfs` (`v2026.10.1+`)**    | **21.46 GB/s** (171.7 Gbps)              | **17.98 GB/s** (143.8 Gbps, `P=64 × c=2`)      | ~0.39–0.52 GB/s     | `P=64` warm `spawn` procs (`skip_instance_cache=True`) + primed `dircache` + striped `32 MiB` `_cat_file`
**Python (`v3.15+`)**          | **20.22 GB/s** (161.8 Gbps)              | **18.50 GB/s** (148.0 Gbps, `P=64 × c=2`)      | ~0.39 GB/s          | `P=64-96` warm `spawn` procs (`wid × 20 ms` stagger) + `16 MiB` striped MRD / `128` writers
**Hadoop/Spark (`v4.0.10+`)**  | **19.40 GB/s** (155.2 Gbps, CRC ON)      | **17.38 GB/s** (139.0 Gbps, 4-JVM; 14.5 1-JVM) | ~0.40–0.45 GB/s     | 16 sharded `FileSystem`s (or 4 executor JVMs) + 128 thr + `64 MiB` splits + `bidi.thread.count=64`
**`gcsfuse` (`v3.13.0+`)**     | **17.22 GB/s** (137.8 Gbps; 16.3 1-mnt)  | **5.34 GB/s** (42.7 Gbps, 4 mnts)              | ~0.15–0.41 GB/s     | `enable-kernel-reader: true` + `grpc-conn-pool-size: 64` (1 mnt) + `open_files × mrd.pool-size ≈ 128-256` + `GOGC=400`
**Rust (`v1.22+`, CloudPath)** | **5.57 GB/s** (44.6 Gbps)                | **3.46 GB/s** (27.7 Gbps)                      | ~0.35 GB/s          | 8 `Storage` clients × `with_grpc_subchannel_count(16)` + 64–128 `ObjectDescriptor`s *(no DirectPath yet)*

--------------------------------------------------------------------------------

## 3. Stack-Specific Line-Rate Recipes

### 3.1 C++ (`google-cloud-cpp` v3.14+ / gRPC 1.85+)

-   **Baseline:** Set `ulimit -n 131072`, `TransferStallTimeoutOption(0s)`,
    `DownloadStallTimeoutOption(0s)`, `ExponentialBackoffPolicy(1ms, 5s, 2.0)`,
    `EnableGrpcMetricsOption(false)`,
    `EnableMultiStreamOptimizationOption(false)`,
    `GrpcBackgroundThreadPoolSizeOption(4..8)`, and warm each shard by opening a
    short `Open()` / appendable upload stream (not `GetBucket`).
-   **Single-process ceiling (16.0 GB/s READ, 5.5 GB/s WRITE):** gRPC defaults
    to **one shared global `EventEngine` (`clamp(NumCPUs, 4, 16)` threads)**.
    Shard across **16–32 `AsyncClient`s** with that default shared
    `EventEngine`, 64–128 pre-opened `ObjectDescriptor`s, and `depth=2`
    pipelined `16 MiB` ranges (**avoid** manually attaching a per-shard
    `EventEngine` on reads under `glibc malloc` — 16 threads/shard thrash
    Linux's process-wide `mmap_lock` on read buffer alloc/free and cut reads
    ~3–4×; use multi-process workers or link `tcmalloc`/`jemalloc` instead). Do
    not rely on `EnableMultiStreamOptimizationOption(true)` (caps at ~1.5 GB/s).
-   **Multi-process for ~173 Gbps READ (21.6 GB/s) & 136 Gbps WRITE (17.0
    GB/s):** Run **32–64 worker processes** (20–25 ms staggered warmup; avoid
    `P >= 96..128` ALTS handshaker storms), each with `1` `AsyncClient` (`bg=4`)
    for reads (`128-256` total `ObjectDescriptor`s, `depth=2` `16 MiB` stripes)
    or **`2` `AsyncClient` shards/proc** for 128-object writes (`P=64 × sh=2`,
    **`2 MiB` `WritePayload(absl::Cord)`**, `Close()` unfinalized), plus
    **`GRPC_ARG_HTTP2_STREAM_LOOKAHEAD_BYTES`** (`67108864` / 64 MiB).
-   **Medium / Small objects:** Use `StartAppendableObjectUpload` (bidi append
    mode — avoid `AsyncClient::InsertObject`, which still calls non-bidi
    `AsyncWriteObject` on zonal buckets) for `~1-4 MiB` writes and plain
    `Open() + Read()` for bulk reads. Pack `≤64 KiB` objects into `16 MiB`
    shards and pipeline 64 in-flight `desc.Read()` calls per `ObjectDescriptor`
    (1.87 GB/s).

### 3.2 Go (`cloud.google.com/go/storage` v1.71+)

-   **Single-process 180 Gbps constructor (no multi-process needed):** Default
    `grpc-go` windows (`64 KiB` stream, `32 KiB` buffers) and `Pool=1` throttle
    Go. Configure **one `storage.NewGRPCClient`** with `WithGRPCBidiReads()`,
    `WithAppendableUploads()`, `WithDisabledClientMetrics()`,
    **`option.WithGRPCConnectionPool(128..256)`**, `GOGC=400`, and tuned HTTP/2
    dial options: `grpc.WithInitialWindowSize(32 << 20)`,
    `grpc.WithInitialConnWindowSize(128 << 20)`,
    `grpc.WithReadBufferSize(4 << 20)`, and `grpc.WithWriteBufferSize(4 << 20)`.
-   **Use `192-256` separate `MultiRangeDownloader` handles (22.48 GB/s READ,
    CRC32C ON):** A *single* `MultiRangeDownloader` with
    `WithMin/MaxConnections(32..128)` serializes through one internal
    `multiRangeDownloaderManager` goroutine (~1.7 GB/s ceiling), and striped
    `NewRangeReader` caps around ~15.7 GB/s due to `io.Copy` overhead. Opening
    **`192-256` separate `MultiRangeDownloader` handles** (`1` stream/MRD,
    `16 MiB` ranges) on `Pool(192..256)` hits **22.48 GB/s (179.9 Gbps)** on
    both single- and multi-object 32 GiB reads in one Go process.
-   **Parallel writes (16.86 GB/s / 134.9 Gbps wall, ~20 GB/s steady-state,
    1-proc):** Scale to `128` concurrent writers pulling `128-256 MiB` shards
    from a shared queue (vs `13.11 GB/s` on static `32 GiB` batches) with
    `WithGRPCConnectionPool(128)`, `ChunkSize=32 MiB` (or `256 KiB` for
    high-concurrency small objects to avoid `N × 16 MiB` RAM blowup),
    `ForceEmptyContentType=true`, and `FinalizeOnClose=false`.

### 3.3 Java (`com.google.cloud:google-cloud-storage` v2.79+)

-   **Client sharding & JVM:** Shard across **64 `StorageOptions.grpc()`**
    clients, each pre-warmed with a short `BlobReadSession` or
    `BlobAppendableUpload` (bounded warmup pool), with
    `.setAttemptDirectPath(true)`, `.setEnableGrpcClientMetrics(false)`, and
    `.setTerminationAwaitJavaTimeDuration(Duration.ofSeconds(1))` (avoids
    shutdown hangs). Set `ulimit -n 131072`, enable Generational ZGC
    (`-XX:+UseZGC -XX:+ZGenerational` on JDK 21–22; default on JDK 23+), reuse
    **2–4 MiB direct `ByteBuffer`s**, and leave **~20–30% vCPU headroom** for
    Netty epoll I/O and ZGC threads (`128-160` worker threads beat `192` on 192
    vCPUs).
-   **Large READs (21.8–22.0 GB/s):** Allocate **1 dedicated `BlobReadSession`
    per worker thread** (`ReadProjectionConfigs.asChannel().withRangeSpec(...)`)
    — never `storage.reader()` or `storage.readAllBytes()` (2.5×–4.2× slower).
    Stripe `32 MiB` ranges across 64 clients × 128–160 threads.
-   **Large & Medium WRITEs (16.85 GB/s 4-JVM / 13.34 GB/s 1-JVM):** Pair **1
    `Storage` client per active upload stream** (`64` clients × `64` parallel
    `BlobAppendableUpload`s in 1 JVM, or 4 JVMs × `16` clients × `32` threads
    pulling `256 MiB` shards from a queue) with
    `FlushPolicy.minFlushSize(16 MiB).withMaxPendingBytes(64 MiB)`, `4 MiB`
    direct `ByteBuffer`s, and `CloseAction.CLOSE_WITHOUT_FINALIZING` (2.1×
    faster than finalize on `4 MiB` bursts). For packed `64 KiB` shards,
    pipeline 64 `RangeSpec`s via `ReadProjectionConfigs.asFutureBytes()`.

### 3.4 Python (`google-cloud-storage[grpc]` v3.15+; v3.17 verified)

-   **Break the GIL with `spawn` worker pools (never `fork`):** Single-process
    `asyncio` caps at ~2.1 GB/s read / ~0.8 GB/s write. Use **64–96 persistent
    `spawn` workers** (1 `AsyncGrpcClient` per process) pre-warmed with a full
    linear stagger (`20 ms × worker_idx`) to eliminate ALTS `GOAWAY [11]`
    stalls.
-   **Large READs (19.5–20.2 GB/s):** Stripe `16 MiB` ranges across 64 `spawn`
    processes (`1-2` `AsyncMultiRangeDownloader`s/proc, depth `4-8`/call) into
    streaming sinks with `enable_checksum=True`.
-   **Large WRITEs (18.50 GB/s wall, ~20.5 GB/s steady-state):** Shard across 64
    `spawn` processes × `c=2` (`128` parallel writers pulling `128 MiB` shards
    from a shared queue), set
    `writer_options={"FLUSH_INTERVAL_BYTES": 128 * 1024 * 1024}`, pass `32 MiB`
    chunks to `append()`, and call `close(finalize_on_close=False)`.

### 3.5 Rust (`google-cloud-storage` v1.22+, CloudPath)

-   **Client & subchannel sizing:** `google-cloud-rust` currently runs `tonic` +
    `rustls` over **CloudPath** (no DirectPath/ALTS yet; ceiling ~5.57 GB/s read
    / ~3.46 GB/s write). Shard across **8 `Storage` clients** with explicit
    `.with_grpc_subchannel_count(16)` (128 total connections; never leave
    default `available_parallelism()` when sharding clients, and avoid >128–256
    total subchannels to prevent H2 straggler stalls).
-   **READs & WRITEs:** Stripe `16 MiB` `ReadRange::segment` calls (depth 2)
    across **64–128 `ObjectDescriptor`s** (4/object for multi-object). For
    writes, parallelize ≥16 `AppendableObjectWriter`s with `16 MiB` `append()`
    chunks + `close()`. For `≤4 MiB` objects, use 1-RTT `send_and_read` /
    `send_and_append` + `close()` at `c=128..256`; pack `≤64 KiB` objects into
    `16 MiB` shards (3.46 GB/s read / 2.03 GB/s write).

### 3.6 Cloud Storage FUSE (`gcsfuse` v3.13+)

-   **Size `mrd.pool-size` inversely to concurrent open files (critical):**
    `mrd.pool-size` creates `N` `MultiRangeDownloader` handles **per open file**
    — target `open_files × mrd.pool-size ≈ 128-256` (`mrd.pool-size: 4-8` for
    16–32 parallel files; `16-64` for 1–4 huge files). Setting
    `mrd.pool-size >= 64` across 32 files opens 2,000+ streams and cuts
    throughput 2×–3×.
-   **Line-rate config (16.3–17.2 GB/s READ; 5.3–5.6 GB/s WRITE):** Set
    `gcs-connection: {client-protocol: grpc, grpc-conn-pool-size: 64}` on 1
    mount (`16`/mount across 4 mounts; using `16` on 1 mount creates straggler
    tails that drop 128 GiB wall speed from `16.3` to `12.6 GB/s`),
    `file-system: {enable-kernel-reader: true, max-read-ahead-kb: 16384,
    max-background: 1024, congestion-threshold: 768}`, `metadata-cache:
    {ttl-secs: -1, stat-cache-max-size-mb: -1, enable-metadata-prefetch: true}`,
    `metrics: {experimental-enable-grpc-metrics: false}`, `GOGC=400`, and
    `write: {enable-streaming-writes: true, finalize-file-for-rapid: false,
    global-max-blocks: -1, max-blocks-per-file: 1}`. Never set
    `max-read-ahead-kb > 16384` (can silently fall back to `128 KiB` on Linux).
-   **Separate FD per stripe & `O_DIRECT` trade-off:** On a single huge file,
    each thread must call `open()+lseek()+read()` on its own FD (~5 GB/s vs 1.14
    GB/s shared-FD `pread()`), yet buffered reads on one inode still hit Linux's
    single-inode page-cache XArray spinlock (~50+ cores kernel `sys`). Adding
    `--experimental-o-direct` with **deep async `io_uring` (`iodepth=8..16`)**
    bypasses that spinlock and reaches **~10.4 GB/s (1 mnt) / ~13.2 GB/s (4
    mnts)** peak on single-file reads — and **~15.1–15.6 GB/s** on multi-file
    reads at **3.7× less CPU** (~23–33 vs ~87–90 cores) with zero page-cache RAM
    duplication. Avoid sync `O_DIRECT` (without deep `io_uring`), which disables
    16 MiB kernel read-ahead and drops to ~6 GB/s.
-   **FUSE vs. native SDK boundary & small files:** Multi-file buffered reads on
    `gcsfuse v3.13.0+` reach **~17.2 GB/s wall-clock** (`16.3 GB/s` on 1 mount)
    with zero code changes, while **writes** plateau at **~5.3–5.6 GB/s** in
    `v3.13.x` due to `/dev/fuse` write serialization. Use native SDKs when you
    need **>6 GB/s writes**, **>13 GB/s single-file reads**, or **20+ GB/s
    without ~85+ cores / page-cache copies**. Never create thousands of tiny
    files in one FUSE dir (Linux VFS `i_rwsem` caps at ~22 files/s; pack into
    shards or `listdir()` prime for reads).

### 3.7 `gcsfs` (`v2026.10.1+`)

-   **Warm `spawn` worker pools (21.0–21.5 GB/s READ):** Use **64 persistent
    `spawn` workers** (full linear `20 ms × worker_idx` startup stagger,
    `skip_instance_cache=True`), finalized objects, primed `dircache`
    (`fs.ls(parent, detail=True)`), `mrd_pool_cache_size >= hot_objects`,
    `max_mrd_pool_cache_queue_size >= conc`, and striped `32 MiB`
    `_cat_file(path, start, end)` × `asyncio` conc=2–4.
-   **WRITEs (17.98 GB/s wall, ~20.3 GB/s steady-state) & packed small shards:**
    Shard across `64` `spawn` workers × `2` concurrent streams (`128` writers
    pulling `128 MiB` shards, `32 MiB` chunks, `finalize_on_close=False`). Keep
    create+finalize concurrency ≤128 to avoid `429 Stream removed`. For dense
    reads on packed `16 MiB` shards, call
    `AsyncMultiRangeDownloader.download_ranges(...)` directly via
    `await fs._get_grpc_client()` (6× faster than `fs.cat_ranges`).

### 3.8 Hadoop / Spark (`gcs-connector` v4.0.10+)

-   **Mandatory baseline:** `fs.gs.client.type=STORAGE_CLIENT`,
    `fs.gs.bidi.enable=true`, `fs.gs.grpc.write.enable=true`,
    `fs.gs.implicit.dir.repair.enable=false`,
    `mapreduce.fileoutputcommitter.algorithm.version=2`.
-   **Line-rate READs (19.4 GB/s, CRC ON) & WRITEs (17.4 GB/s 4-JVM / 14.5 GB/s
    1-JVM, CRC ON):** Inside one JVM, sweet spot is **16 sharded `FileSystem`s ×
    96–128 threads** — sharding inside one JVM requires **both**
    `fs.gs.impl.disable.cache=true` and
    `fs.gs.storage.client.cache.enable=false` (otherwise all `FileSystem`s
    collapse onto one shared `GrpcStorageImpl`). Set `ulimit -n 131072`,
    `64 MiB` splits, `fs.gs.bidi.thread.count=64`,
    `fs.gs.bidi.cache.max.size >= active files`,
    `fs.gs.outputstream.buffer.size=16777216` (or `33554432`), and
    `fs.gs.bidi.finalize.on.close=false` — pushing one JVM to 32 shards × 192
    threads regresses from GC/Netty contention, so split across **4–8 Spark
    executor JVMs** on 192-vCPU hosts. Compact `≤64 KiB` files into ≥16 MiB
    Parquet/shard files and prefer buffered `seek()+read()` (or `readVectored`
    on Hadoop 3.3.5+) over `readFully()` loops.

--------------------------------------------------------------------------------

## 4. Esoteric Options: Why We Set Them & When to Skip

Use this table to decide which low-level tuning knobs apply to your workload and
which defaults to keep:

Option / Knob                                                                               | Why We Set It                                                                                                                                 | When to Skip / Keep Default
:------------------------------------------------------------------------------------------ | :-------------------------------------------------------------------------------------------------------------------------------------------- | :--------------------------
**C++** `Transfer/DownloadStallTimeoutOption(0s)`                                           | Eliminates per-message `EventEngine` timer global mutex contention at high QPS / multi-GB/s throughput.                                       | Low-QPS apps that rely on built-in per-RPC stall detection instead of app deadlines or keepalives.
**C++** `ExponentialBackoffPolicy(1ms, 5s, 2.0)`                                            | Makes zonal routing-token redirects nearly instant instead of stalling 1 s on the default backoff.                                            | Non-zonal/WAN traffic or heavily contended buckets where aggressive 1 ms retries amplify load.
**C++** `EnableMultiStreamOptimizationOption(false)`                                        | Prevents opening an unused 2nd stream on small/random reads or when you already stripe manually.                                              | Single-threaded sequential downloads >128 MiB where you do not manually stripe ranges.
**C++** `GRPC_ARG_HTTP2_STREAM_LOOKAHEAD_BYTES` (`67108864` / 64 MiB)                       | Removes HTTP/2 flow-control throttling once multi-process workers remove the `EventEngine` ceiling.                                           | Memory-constrained VMs or single-process workloads under ~16 GB/s.
**C++/Go/Java/`gcsfuse`** Disable gRPC client metrics                                       | Removes per-RPC OpenTelemetry overhead and 30 s shutdown flush hangs on high-QPS paths.                                                       | Services actively exporting Cloud Monitoring gRPC/DirectPath metrics for observability.
**Go** `WithInitialWindowSize(32 MiB)` / `ConnWindow(128 MiB)` / `4 MiB` buffers            | Overrides tiny `grpc-go` defaults (`64 KiB` / `32 KiB`) that throttle 100-200 Gbps links.                                                     | Memory-constrained services holding thousands of mostly idle connections.
**Go/`gcsfuse`** `GOGC=400`                                                                 | Cuts Go GC CPU overhead during sustained multi-GB/s buffer churn.                                                                             | Tight RAM budgets where higher heap headroom risks OOM kills.
**Go** `ForceEmptyContentType=true`                                                         | Avoids 512 B MIME content-sniffing interference on small early flushes.                                                                       | Workloads relying on automatic MIME-type detection on uploaded objects.
**Java** `setTerminationAwaitJavaTimeDuration(1s)` + Generational ZGC                       | Avoids slow shutdown hangs on pooled gRPC clients and eliminates GC pause spikes at 10-20 GB/s.                                               | Small-heap / low-QPS apps or shutdowns requiring >1 s graceful in-flight RPC drain.
**Python/`gcsfs`** `spawn` + `20 ms × worker_idx` stagger                                   | `fork` breaks gRPC channels; linear stagger prevents GCE ALTS handshaker `GOAWAY [11]` storms.                                                | Single-process apps or small pools (<16 processes) that never saturate the ALTS handshaker.
**Python / `gcsfs`** `FLUSH_INTERVAL_BYTES` (Python) & `skip_instance_cache=True` (`gcsfs`) | Cuts flush RPC overhead on bulk Python `AsyncAppendableObjectWriter` I/O; prevents `gcsfs` reusing a client bound to a closed `asyncio` loop. | Low-latency WALs needing small flushes (`FLUSH_INTERVAL_BYTES`), or single long-lived event loops (`skip_instance_cache`).
**`gcsfuse`** `enable-kernel-reader: true` vs. `file-cache`                                 | Mutually exclusive: kernel reader streams 16 MiB read-ahead for single-pass bulk reads.                                                       | Hot multi-epoch working sets that fit in local SSD — disable kernel reader and use `file-cache`.
**Hadoop** `fs.gs.implicit.dir.repair.enable=false`                                         | Rapid enforces HNS, so flat-bucket implicit-directory repair scans are wasted control-plane RPCs.                                             | Non-HNS / Standard GCS buckets (never needed on Rapid).
**All stacks** `FinalizeOnClose=false` / `CLOSE_WITHOUT_FINALIZING`                         | Skips control-plane finalize RTTs (1.5×–2.1× faster burst writes; avoids `429` above ~128 creates).                                           | Downstream consumers that require object finalization as an immutability or completion signal.
