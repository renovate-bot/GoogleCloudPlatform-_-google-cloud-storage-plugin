# AI/ML Workload Patterns on Rapid Bucket

*Empirically validated patterns for LLM inference, distributed training, RLHF,
multimodal data loading, and vector/ANN serving on GCS Rapid Bucket — including
where zero-code connectors (`gcsfuse` / `gcsfs`) deliver most of the gain vs.
where native Rapid gRPC SDKs are worth the extra code.*

## Where Rapid Replaces Provisioned Infra vs. Where It's a Tier

AI/ML Pattern                               | Replaces Today's Provisioned Infra                                                       | Tier Role & Honest Boundary
:------------------------------------------ | :--------------------------------------------------------------------------------------- | :--------------------------
**1. Model Weight Loading & Multi-LoRA**    | Baked VM/container images, 24/7 provisioned parallel/network filesystems, or P2P staging | **Direct replacement** — `$0/hr` idle, scales to 1,000s of replicas at 15 TB/s aggregate.
**2. Shared L3 KV-Cache / Prefix Offload**  | Multi-TB distributed in-memory cache clusters or unshared local NVMe                     | **Shared L3 tier** (below GPU HBM L1 & host DRAM L2) — pay-per-GiB storage, shared across all replicas in a zone, 10×–50× faster than recomputing long-context prefill.
**3. Distributed Checkpointing & Recovery** | 24/7 peak-provisioned parallel or shared POSIX filesystems                               | **Direct replacement** — checkpointing is idle ~95% of the time; `$0/hr` idle + zero POSIX cluster ops.
**4. Async RLHF Rollout Streaming**         | RAM-bounded object stores (lost on preemption) or self-managed message brokers           | **Direct replacement** — survives preemptions, multi-TiB replay depth, zero broker ops.
**5. Multimodal Sharded Data Loading**      | Provisioned shared filesystems or manual per-node local SSD dataset staging              | **Direct replacement** for PB-scale datasets; pair with local SSD `gcsfuse` `file-cache` when a hot working set repeats across epochs.
**6. Disk-Backed Vector / ANN Serving**     | Stateful block-storage / NVMe vector DBs (rebalancing & warmup storms)                   | **Direct replacement for RAG & warm/cold search** (~10 ms retrieval is noise next to LLM generation). Not a solo replacement for `<2 ms` ad-tech ANN (keep ultra-hot tier in RAM/local NVMe).

## Connector vs. Native SDK Decision Matrix

AI/ML Pattern                                             | Start With                                                                                                                                       | Drop Down to Native SDK When                                                                                      | Verified Rapid Impact
:-------------------------------------------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------- | :---------------------------------------------------------------------------------------------------------------- | :--------------------
**1. LLM Model Weight Loading & Multi-LoRA Swapping**     | **Tuned `gcsfuse`** (zero code: ~7.3 GB/s cold load, 3.8× vs Std)                                                                                | Sub-2 s cold-start (>100 Gbps direct-to-RAM, no page-cache duplication) or tight LoRA swap p99 (<100 ms)          | **1.35 s** 16 GiB cold load (**12.7 GB/s**); **57 ms p50 / 83 ms p99** 32 MiB LoRA swap (17× better p99 than default `gcsfuse`)
**2. Shared L3 KV-Cache & Prefix-Cache Offloading**       | **Native Rapid SDK** (`BidiWriteObject` + persistent MRD pool)                                                                                   | *(Only use `gcsfuse` `file-cache` for static read-only system-prompt files)*                                      | **2.6 ms** 256 KiB offload (21×); **7.0 ms** 16 MiB prefix fetch (11×); **14.8 GB/s** burst; **7.5×–33×** lower op cost
**3. Distributed Training Checkpointing & Fast Recovery** | **Native `gs://` (`gcs_grpc`)** for JAX/TensorStore checkpointers (`orbax-checkpoint >= 0.12`); **tuned `gcsfuse`** for POSIX-only checkpointers | Single host needs >5.6 GB/s save, low CPU / zero page-cache double-copy, or >13 GB/s single-file restore          | Native `gcs_grpc`: **2.2×** faster vs Std `gs://` & **3.8×–5.3×** vs `gcsfuse`; tuned `gcsfuse`: **16–17 GB/s** multi-file restore + **~100 ms O(1)** HNS commit
**4. Async RLHF / Post-Training Rollout Streaming**       | **Native Rapid SDK** (unfinalized appendable stream + persistent live tail)                                                                      | *(Only use connectors for coarse-grained 10–60 s finalized batch dumps)*                                          | **2.2–4.4 ms** e2e Actor→Learner (**26×–47×** faster), **0 `LIST`**, **23k traj/s** (754 MB/s) across 8 actors
**5. Multimodal Sharded Data Loading & Random Shuffle**   | **`gcsfuse` `file-cache`** if working set fits Local SSD; **`gcsfs` + packed shards** otherwise                                                  | TB/PB-scale streaming random shuffle exceeding Local SSD → persistent `AsyncMultiRangeDownloader.download_ranges` | **57.9k samples/s** (3.8 GB/s) on Local SSD `file-cache`; **42.9k samples/s** (2.8 GB/s, 4.4 ms p50) streaming direct over Rapid
**6. Disk-Backed Vector / ANN Index & Real-Time Deltas**  | **Native Rapid SDK** (persistent read handle + pipelined hop reads + delta WAL)                                                                  | *(Only use `gcsfuse` `file-cache` for immutable read-only POSIX-only indexes)*                                    | **1.31 ms/hop**, **10.65 ms** 8-hop query (**25×**), **1,157 QPS** (37k reads/s), **3.66 ms** e2e delta visibility (**29×**)

--------------------------------------------------------------------------------

## Pattern 1: LLM Inference Model Weight Loading & Multi-LoRA Swapping

**Connector vs. SDK:** Start with **tuned `gcsfuse`** for base model cold-starts
(zero code changes in inference servers: cuts 16 GiB sharded FP16 cold load 3.8×
to ~2.35 s / 7.3 GB/s). Drop down to a **native Rapid SDK** (`AsyncGrpcClient` +
`AsyncMultiRangeDownloader` in Python, or Go/C++/Java) when autoscaling needs
sub-2 s cold-starts without Linux page-cache memory duplication (preserving host
RAM for KV-cache) or strict `<100 ms` p99 on Multi-LoRA hot-swaps.

-   **Zero-code `gcsfuse` recipe & `mmap` prefetch trap:** Mount with
    `client-protocol: grpc`, `grpc-conn-pool-size: 64`,
    `max-read-ahead-kb: 16384`, `metadata-cache.ttl-secs: -1`, `GOGC=400`, and
    keep `enable-kernel-reader: true` (default). **Critical inference-engine
    gotcha:** Serving frameworks (e.g., vLLM) check `is_net_fs` only for
    standard network filesystem types, miss `fuse.gcsfuse`, and fall back to
    sequential `mmap` page faults (**5× slower on Rapid, >150× slower on
    Standard**). Always enable explicit sequential prefetch (e.g.,
    `--safetensors-load-strategy=prefetch` with threads ≥ shard count). Rapid's
    mandatory HNS exposes nested `model/` and `lora/` directories without
    `--implicit-dirs`.
-   **Direct-to-RAM SDK recipe & host-CPU copy ceiling:** Once Rapid cuts
    network load time to `<1 s`, sequential single-threaded host-RAM tensor
    `copy_()` / zero-page faults become the bottleneck. Pipeline per-shard/layer
    transfers directly into pre-allocated pinned RAM or device HBM via a
    pre-warmed `spawn` pool (16–32 lightweight workers that do **not** re-import
    heavy ML frameworks, staggered 20–30 ms on startup) streaming `16 MiB`
    ranges via `AsyncMultiRangeDownloader.download_ranges` (~12.7 GB/s / 101
    Gbps). Release `frombuffer`/`memoryview` views before closing
    `SharedMemory`.
-   **Multi-LoRA layout:** Even with `mrd.pool-size: 1`, a cold `gcsfuse` mount
    can hit a ~1.4 s first-open p99 spike on `32 MiB` adapters. For tight
    `<100 ms` p99, read finalized adapters directly via
    `AsyncMultiRangeDownloader` (4 × 8 MiB ranges: ~57–60 ms p50 / ~77–83 ms
    p99, **17×–19× better p99** than `gcsfuse`); pack tiny adapters (`≤8 MiB`)
    into a single finalized LoRA bank object with 1 persistent MRD handle.

--------------------------------------------------------------------------------

## Pattern 2: Shared L3 KV-Cache & Prefix-Cache Offloading

**Connector vs. SDK:** Use a **native Rapid SDK** (`BidiWriteObject` +
`Flush()`, and pooled `MultiRangeDownloader` / `ObjectDescriptor`). Dynamic
cross-replica prefix offloading/fetching requires immediate visibility on
unfinalized shards and pipelined multi-layer range reads (~2.3 ms block miss,
~7.0 ms 16 MiB prefix fetch, ~14.8 GB/s aggregate). Only use `gcsfuse`
`file-cache` for static, read-mostly system-prompt files.

-   **Never write 1 object per KV block or per layer:** Using compatibility-only
    stateless HTTP/JSON (instead of `BidiWriteObject` append mode) to write 1
    object per block on Rapid is *slower* than Standard (~67 ms vs ~54 ms for
    256 KiB; ~135 ms vs ~98 ms for 16 MiB) and multiplies object-create fees by
    layer count.

-   **Stripe large prefix offloads (`≥8-16 MiB`) across `4-8` open unfinalized
    shards per prefill worker:** A single appendable stream caps 16 MiB prefix
    offloads around ~144 ms; striping `32 × 512 KiB` layers across 8 open shards
    (`Write()` + `Flush()` in parallel) cuts offload latency **8.2×** to ~17.7
    ms p50 (and 256 KiB single blocks to ~2.6 ms p50) with zero creates
    (7.5×–33× lower op cost).

-   **External prefix index + zero-copy buffer loading (eliminate
    lookup-before-load tax):** Real KV-cache engines check key presence
    (`lookup_and_lock`) across all layers *before* loading — backing lookups
    with GCS `HEAD`/`exists()` adds **53–55 ms** to TTFT before a single byte is
    fetched. Store `prefix_hash → [(shard_obj, offset, len), ...]` in an
    in-memory index (Valkey/Redis or appendable WAL) to cut lookup to `<0.1 ms`
    (zero `LIST`/ `HEAD`). Wrap pre-allocated tensor `memoryview`s in a thin
    `io.RawIOBase` so `download_ranges()` writes zero-copy into KV buffers, and
    assign **dedicated non-overlapping persistent read handles** per concurrent
    serving slot (shared MRD `Wait()` causes head-of-line blocking).

-   **Avoid single-thread Python GIL ceilings & reclaim via async rotation:** A
    single Python `asyncio` adapter thread caps concurrent prefix bursts at
    `~0.9 GB/s` (vs. `14.8 GB/s` native Go). Run 1 adapter per TP/worker `spawn`
    process or implement the adapter as a native C++/Go shared plugin. Pre-open
    new shards asynchronously at target size (4–16 GiB) and delete expired
    shards after evicting their index entries.

--------------------------------------------------------------------------------

## Pattern 3: Distributed Training Checkpointing & Fast Recovery

**Connector vs. SDK:**

-   **JAX / TensorStore checkpointers (`orbax-checkpoint >= 0.12`,
    `tensorstore >= 0.1.86`):** **Point directly at `gs://` — do NOT route
    through `gcsfuse`!** Recent versions auto-detect zonal buckets and switch to
    TensorStore's native `gcs_grpc` DirectPath driver (`400 MiB` OCDBT target),
    delivering **2.2× faster saves** than Standard `gs://` and **3.8×–5.3×
    faster saves** than routing OCDBT through `gcsfuse`. Leave
    `TENSORSTORE_GCS_BACKEND` unset (or `gcs_grpc`); setting `gcs` forces legacy
    HTTP.
-   **POSIX-only checkpointers (e.g., PyTorch DCP / Megatron-LM):** **Tuned
    `gcsfuse` (`v3.13+`) is the default winner** — zero code changes, ~2.5–5.6
    GB/s per-node save, ~16–17 GB/s per-node multi-file restore, and ~100 ms
    O(1) atomic directory commits via Rapid HNS. Drop down to a native SDK when
    a single host needs `>5.6 GB/s` save, lower FUSE CPU (~85+ cores), or zero
    page-cache double-copying.

-   **Avoid oversized POSIX OCDBT files & single-file funnels:** On POSIX mounts
    (including `gcsfuse`), OCDBT defaults to a **`2 GiB` target data file
    size**, packing a 4 GiB checkpoint into only 2 files and starving Rapid's
    1-writer/object limit (`~0.15-0.4 GB/s` via `gcsfuse`). If a legacy wrapper
    forces POSIX + OCDBT, lower `target_data_file_size` to `128-256 MiB` (**3.3×
    faster save**). For POSIX rank checkpointers, write 1 shard per rank
    (`≥512 MiB-1 GiB`/rank) with `enable-streaming-writes: true` (disabling it
    stages locally and makes Rapid slower than Standard),
    `finalize-file-for-rapid: false`, `write.global-max-blocks: -1`,
    `write.max-blocks-per-file: 1`, `write.block-size-mb: 32`,
    `grpc-conn-pool-size: 64` (1 mount; `16`/mount across 4 mounts),
    `metrics.experimental-enable-grpc-metrics: false`, and `GOGC=400`.

-   **Size `mrd.pool-size` by open file count on cold recovery:** Target
    `open_files × mrd.pool-size ≈ 128-256` (e.g., `mrd.pool-size: 4` for 32–64
    concurrent shards; `8` for 16–32 shards; see `references/line-rate.md`) to
    avoid opening excessive streams on `<2 s` restores (`~16-17 GB/s` multi-file
    restore).

-   **O(1) atomic directory commit & tiering:** Stage shards in `step_N.tmp/`,
    write a `_COMMITTED` marker, and call `os.rename("step_N.tmp", "step_N")`
    (~92–130 ms O(1) on Rapid HNS vs. unsupported/copy-delete on flat buckets).
    Keep frequent step checkpoints on zonal Rapid and asynchronously tier
    milestone checkpoints to regional GCS Standard for 3-AZ durability.

--------------------------------------------------------------------------------

## Pattern 4: Async RLHF / Post-Training Rollout Streaming (Actor → Learner)

**Connector vs. SDK:** **Native Rapid SDK is required** for sub-10 ms async
Actor→Learner streaming (~2.2–4.4 ms e2e, zero `LIST`). Connectors cache file
sizes/`dircache` and are only suitable for coarse-grained (10–60 s) finalized
batch dumps.

-   **1 unfinalized appendable rollout stream per Actor:** Flush a tiny header
    at Actor startup so Learners can open the stream immediately, then append
    length-prefixed framed trajectories (`magic | len | seq | ts | payload`) and
    call `Flush()` without finalizing.
-   **Zero-`LIST` live tailing on a persistent read handle:** Keep 1 open
    `ObjectDescriptor` / `MultiRangeDownloader` / `AsyncMultiRangeDownloader`
    per Actor stream. Polling `Read(cursor, 4 MiB)` at live EOF on an
    unfinalized object returns `OK` with `0` bytes (no `OUT_OF_RANGE`, no
    reopen) and immediately delivers newly flushed bytes on the next read; sleep
    `200 µs-1 ms` with backoff on 0-byte polls and buffer partial frames
    cleanly.
-   **Batch `B=8` per `Flush()` & scale across Actors:** `B=8` boosts
    single-stream throughput **6.5×** and cuts flush cost **8×** at ~4–6 ms p50
    e2e; multiple Actor streams scale linearly to **23k–36k traj/s** (370–750
    MB/s). Pre-open next segments asynchronously and delete consumed segments in
    the background.
-   **Python sync-to-async bridge & Learner GIL fan-in:** Most Python RL rollout
    queues (`put`/`get`) are synchronous while Python Rapid streams are
    `asyncio`-only. Run 1 daemon `asyncio` event-loop thread per worker/queue,
    dispatch via `asyncio.run_coroutine_threadsafe(...).result()`, release any
    `memoryview` slices before compacting `bytearray` frame buffers
    (`del buf[:pos]` raises `BufferError` otherwise), and install
    `google-cloud-storage[grpc]` + `google-crc32c` explicitly. Above ~100 MB/s
    multi-actor fan-in, shard Python Learner consumers across `spawn` processes
    (never `fork`) to avoid GIL deserialization queueing.

--------------------------------------------------------------------------------

## Pattern 5: Multimodal Sharded Data Loading & Random Shuffling

**Connector vs. SDK:** Never store individual `≤64 KiB` samples on Rapid —
per-object `BidiReadObject` open overhead makes them **slower than Standard**
(0.67×–0.87×). Always pack samples into **`32-256 MiB` finalized indexed
shards** (Parquet, Bagz, ArrayRecord; `finalize_on_close=True`). On indexed
formats, Rapid's fast selective/random reads over pre-opened handles enable
**smaller batch sizes for peak throughput** without caching whole objects or
large sample buffers — critical when **(a) there is no Local SSD** (e.g.,
accelerator VMs without Local SSD, saving host RAM) or **(b) Local SSD is
reserved** for hierarchical checkpoints or RL rollout outputs/reads. Choose by
working-set size:

-   **3-tier working-set rule (RAM → Local SSD → Streaming DirectPath):**
    -   **Fits in host RAM:** Default `gcsfuse` (`enable-kernel-reader: true`) +
        sharded random-access files (e.g., `ArrayRecord`) hits **~47k rec/s (3.1
        GB/s)** via Linux page cache with zero code changes.
    -   **Exceeds RAM, fits on Local SSD:** Switch `gcsfuse` to
        `file-system.enable-kernel-reader: false`, `file-cache.max-size-mb: -1`,
        and `file-cache.cache-file-for-range-read: true` (**~45–58k rec/s,
        3.0–3.8 GB/s**, **7×–12×** faster than Standard / kernel-reader SSD
        miss).
    -   **Exceeds Local SSD (TB/PB-scale streaming random shuffle):** Use
        `spawn` DataLoader workers (never `fork`, staggered 20–30 ms on init)
        with 1 persistent `AsyncMultiRangeDownloader` per hot shard per worker.
        For picklable synchronous `RandomAccessDataSource`s (e.g., Grain with
        multi-threaded `ReadOptions`), strip live clients in `__getstate__`,
        lazily spawn 1 daemon `asyncio` loop thread per PID, and pass
        `skip_instance_cache=True` if using `gcsfs` with custom loops. Group
        each batch's offsets by shard into `download_ranges(...)` (**21.7–42.9k
        rec/s, 1.4–2.8 GB/s** — **6×** faster than `gcsfs._cat_ranges`, **22×**
        faster than individual small files on Rapid).

--------------------------------------------------------------------------------

## Pattern 6: Disk-Backed Vector / ANN Index & Real-Time Delta Serving

**Connector vs. SDK:** **Native Rapid SDK is strongly recommended.** Multi-hop
graph/IVF-PQ ANN search is latency-bound by serial hops (`K=4-8` scattered
`4-16 KiB` range reads per hop), and real-time delta serving requires sub-5 ms
cross-node tailing. Only use `gcsfuse` `file-cache` for immutable, read-only
POSIX-only vector binaries.

-   **Persistent read handle + pipelined hop reads (~25× faster):** Cold
    `reader()` per hop on Rapid (~256 ms for 8 hops) is nearly as slow as
    Standard HTTP (~270 ms). Keep a persistent read handle open on each index
    partition (in Java `google-cloud-storage:2.79+`, allocate **1 dedicated
    `BlobReadSession` per worker thread** across sharded clients — `readAs()` is
    not thread-safe for unsynchronized concurrent calls) and pipeline all `K`
    neighbor ranges of each hop together (`asFutureBytes()` / `read_range` /
    `download_ranges`) for **~1.3 ms/hop**, **~10.7 ms** 8-hop queries, and
    **1,150+ QPS (37k reads/s)** across 16 workers.
-   **Pipelined `prefetch_lists`, contiguous `[codes | ids]`, & OpenMP thread
    visibility:** Pack `[codes | ids]` contiguously per posting list so each
    list takes 1 range read instead of 2 (`nprobe` instead of `2 × nprobe`), and
    pipeline all `nprobe` (or `nq × nprobe`) range reads concurrently in
    `prefetch_lists()` (**4.3×** extra speedup over sequential warm DirectPath
    reads: `41.1 ms → 9.5 ms`, **53.5×** vs Standard). **Critical OpenMP trap:**
    The calling thread invokes `prefetch_lists()` before
    `#pragma omp parallel for` scans from worker threads — storing prefetched
    buffers in `thread_local` silently misses 100% of worker reads; publish
    prefetched buffers into a **thread-safe shared slot cache**. Upload
    `>20 MiB` index artifacts via `StartAppendableObjectUpload` + `Finalize()`
    (C++ REST default triggers HTTP 400).
-   **Real-time delta WAL without `LIST`:** Append incremental vector deltas to
    a long-lived unfinalized WAL (`Flush()` without finalizing) and let serving
    replicas tail from their last byte offset over a persistent read handle
    (**~2.2–3.7 ms** e2e cross-node visibility vs. `105-114 ms` with
    object-per-delta + `LIST`), compacting into the base ANN index
    asynchronously.
