# SDK Optimizations for Rapid Bucket (C++, Go, Java, Python, Rust)

*Use the Rapid-enabled GCS SDKs below to move off stateless object-storage
patterns and override REST/immutable-object defaults.*

## 1. Cross-SDK Common Principles

1.  **For best performance, use only `BidiWriteObject` (append mode) and
    `BidiReadObject` over gRPC:** XML/JSON HTTP, non-append gRPC transfer calls,
    and `gocloud.dev/blob` exist for compatibility only.
2.  **Keep streams and read handles open:** Reuse appendable writers and
    persistent read handles (`ObjectDescriptor`, `MultiRangeDownloader`,
    `BlobReadSession`, `AsyncMultiRangeDownloader`) to stay on the ~0.5–2 ms
    data plane and avoid repeated open/redirect RTTs.
3.  **Keep objects unfinalized by default; rotate asynchronously:** Call
    `Flush()` for immediate durability and cross-node visibility; finalize only
    if your app needs a completion signal. Pre-open the next segment at ~75%
    capacity and offload teardown/finalization asynchronously.
4.  **Use tailing reads (zero `LIST`):** Consumers following a live writer keep
    one `BidiReadObject` handle open and issue range reads from their last known
    offset to tail new data in ~0.5–2 ms without `LIST` calls or reopens.
5.  **Batch writes & pipeline reads:** Group-commit multiple small records per
    `Flush()` and submit all range reads on an open handle before draining.
6.  **Channel & handle scaling:** On DirectPath, xDS load-balances subchannels
    per channel — only pool channels/clients when profiling shows contention or
    on CloudPath. For hot single-object fan-in, pool read handles and coalesce
    duplicate tail probes (`singleflight`).

## 2. SDK Comparison Matrix

Language   | Package / Crate                                            | Rapid gRPC Entry Point                                                                                    | Appendable Write Primitive                                                                         | Persistent Read Primitive
:--------- | :--------------------------------------------------------- | :-------------------------------------------------------------------------------------------------------- | :------------------------------------------------------------------------------------------------- | :------------------------
**C++**    | `google-cloud-cpp` (`v3.14.0+` / gRPC `1.85+` recommended) | `gcs::AsyncClient(opts)`                                                                                  | `client.StartAppendableObjectUpload(...)` + `Flush()`                                              | `client.Open(...)` → `gcs::ObjectDescriptor::Read(...)`
**Go**     | `cloud.google.com/go/storage` (`v1.71.0+` recommended)     | `storage.NewGRPCClient(ctx, WithGRPCBidiReads(), WithAppendableUploads(), WithDisabledClientMetrics())`   | `obj.NewWriter(ctx)` / `NewWriterFromAppendableObject(...)` + `Flush()`                            | `obj.NewMultiRangeDownloader(ctx)`
**Java**   | `com.google.cloud:google-cloud-storage` (`v2.79.0+`)       | `StorageOptions.grpc().setAttemptDirectPath(true).setEnableGrpcClientMetrics(false).build().getService()` | `storage.blobAppendableUpload(blobInfo, config)` (`BlobAppendableUpload`)                          | `storage.blobReadSession(blobId)` (`BlobReadSession`)
**Python** | `google-cloud-storage[grpc]` (`v3.15.0+`; `v3.17+` verif.) | `AsyncGrpcClient` (`attempt_direct_path=True` default)                                                    | `AsyncAppendableObjectWriter`                                                                      | `AsyncMultiRangeDownloader`
**Rust**   | `google-cloud-storage` (`v1.22.0+` recommended)            | `Storage::builder().with_grpc_subchannel_count(N).build().await`                                          | `open_appendable_object` / `reopen_appendable_object` (`--cfg google_cloud_unstable_storage_bidi`) | `client.open_object(...)` → `ObjectDescriptor::read_range(...)` (stable)

## 3. C++ (`google-cloud-cpp` Async gRPC)

*Verified against `google-cloud-cpp` 3.14.0 (`//:storage_grpc` +
`//:experimental-storage_grpc`) and gRPC 1.85.1.*

### Critical Out-of-the-Box Pitfalls & Fixes

1.  **Disable per-message stall watchdog timers (critical at high QPS):** By
    default, `AsyncClient` creates/cancels a gRPC alarm on every read and write
    message, contending on a global EventEngine mutex. Set
    `TransferStallTimeoutOption(0s)` and `DownloadStallTimeoutOption(0s)` (rely
    on gRPC keepalives or application deadlines instead).
2.  **Fast redirect backoff, metrics overhead & xDS warmup:** Set
    `ExponentialBackoffPolicy(1ms, 5s, 2.0)` so zonal routing-token redirects
    are instant instead of stalling 1 s. Set `EnableGrpcMetricsOption(false)`
    (in `google::cloud::storage_experimental`, `grpc_plugin.h`) if not exporting
    Cloud Monitoring OTel metrics (avoids per-RPC overhead and ~30 s shutdown
    flush stalls). Warm each shard with a short `Open()` / appendable stream
    (not `GetBucket`, which hits a different frontend); cold bootstrap ~2 s.
3.  **Shard `AsyncClient` & raise `ulimit -n`:** Each `AsyncClient` serializes
    completions behind one CompletionQueue, so start at 4–12 shards (4–8 bg
    threads each) for latency/low-QPS apps, scaling to 16–32 shards or 32–64
    procs for line rate (`references/line-rate.md`). **Critical FD trap:** On
    DirectPath, xDS opens many backend sockets — default `ulimit -n 1024` causes
    `EMFILE` crashes; raise `ulimit -n 131072`. Leave `GrpcNumChannelsOption`
    unset on DirectPath; only set multi-channel (e.g., 4) on CloudPath.
4.  **Disable unused multi-stream prefetch & tune read handles:** Set
    `EnableMultiStreamOptimizationOption(false)` unless doing `>128 MiB`
    sequential downloads (avoids opening an unused second stream). For
    single-threaded reads, 1 warm `ObjectDescriptor` gives the lowest p50; at
    high thread concurrency, pool handles across shards and pipeline batch reads
    (submit all `desc.Read()` + initial `reader.Read()` futures before
    draining).
5.  **`InitialReadRanges` on `Open()` for cold reads:** Saves 1 data-plane RTT
    (modest ~8–15% win on co-located DirectPath where `Open()` dominates, larger
    relative win on higher-RTT paths). *Caveats:* 5 MiB unclaimed cap; follow-up
    `desc.Read(off, len)` must match exactly; empty objects can return
    `OUT_OF_RANGE` (fall back to plain `Open()`); client-side CRC32C validation
    is skipped on pre-warmed ranges in v3.12+.
6.  **Drain readers, avoid REST `gcs::Client`, & use
    `WritePayload(vector<string>)`:** Pass a vector of buffers to avoid write
    copies, multiplex via `.then(...)`, and drain every `AsyncReader` even on
    error. Avoid sync REST `gcs::Client` on Rapid (uploads exceeding
    `MaximumSimpleUploadSizeOption`, default 20 MiB, fall back to HTTP resumable
    upload and fail with `400 Bad Request`).

```cpp
namespace gcs = ::google::cloud::storage;
namespace gcs_ex = ::google::cloud::storage_experimental;

auto opts = google::cloud::Options{}
    .set<gcs::TransferStallTimeoutOption>(std::chrono::seconds(0))
    .set<gcs::DownloadStallTimeoutOption>(std::chrono::seconds(0))
    .set<gcs::BackoffPolicyOption>(
        std::make_shared<gcs::ExponentialBackoffPolicy>(
            std::chrono::milliseconds(1), std::chrono::seconds(5), 2.0))
    .set<gcs_ex::EnableGrpcMetricsOption>(false)
    .set<gcs::EnableMultiStreamOptimizationOption>(false)
    .set<google::cloud::GrpcBackgroundThreadPoolSizeOption>(8);
```

> [!WARNING]
>
> **Experimental / internal optimizations (may break across SDK/gRPC upgrades;
> skip unless you hit the exact bottleneck below):**
>
> -   **Dedicated `EventEngine` per shard:** gRPC defaults to **one shared
>     global `EventEngine` (`clamp(NumCPUs, 4, 16)` threads)**. Attaching one
>     `CreateEventEngine()` per shard via `GRPC_ARG_EVENT_ENGINE` (keep alive
>     past `AsyncClient` destruction) can speed up single-process **writes**,
>     but spawns 16 threads/shard that thrash Linux's `mmap_lock` under
>     `glibc malloc` on read buffer alloc/free (~3–4× slower reads). Keep the
>     shared `EventEngine` (or link `tcmalloc`/`jemalloc`), and prefer
>     multi-process for bulk line-rate I/O.
> -   **Combined payload + `Flush()`:** Public `AsyncWriter::Flush()` takes zero
>     args (2 outbound frames per small append); internal
>     `AsyncWriterConnection::Flush(gcs::WritePayload)` packs payload, CRC32C,
>     and flush into 1 frame. Use only for latency-critical small WAL appends;
>     skip for bulk writes or when public-API stability is required (*v3.12.0
>     bug:* stop flushing after a permanent stream error to avoid hanging).

## 4. Go (`cloud.google.com/go/storage`)

*Verified against `cloud.google.com/go/storage v1.71.0` and
`google.golang.org/grpc v1.85.0`.*

```go
client, err := storage.NewGRPCClient(ctx,
    storage.WithGRPCBidiReads(),
    storage.WithAppendableUploads(),
    storage.WithDisabledClientMetrics(), // omit OTel metrics overhead if unused
)
```

### Critical Out-of-the-Box Pitfalls & Fixes

1.  **`WithAppendableUploads()` is mandatory for Rapid gRPC writes:** Omitting
    `storage.WithAppendableUploads()` (or `w.Append = true`) fails with
    `InvalidArgument: This bucket type only supports appendable objects`, even
    for finalized writes.
2.  **Keep objects unfinalized by default (`FinalizeOnClose` trap if sealing):**
    `w.FinalizeOnClose` defaults to `false` (recommended). If sealing is needed,
    set `w.FinalizeOnClose = true` *before* the first `Write()` — mutating it
    after `Write()`/`Flush()` is **silently ignored**. For takeover writers
    (`NewWriterFromAppendableObject`), the constructor opens the stream
    immediately, so pass `&storage.AppendableWriterOpts{FinalizeOnClose: true}`
    instead of setting `w.FinalizeOnClose` afterward.
3.  **`MultiRangeDownloader.Add(dst, offset, 0, cb)` tailing pitfall:** Passing
    `length == 0` validates against the initial `Attrs.Size` cached at stream
    open - hiding newly appended bytes in older versions and spamming stderr
    (`received N more bytes than requested`) in `v1.71.0`. *Fix:* Pass an
    **explicit positive chunk length** (e.g., `4 << 20`) to tail newly flushed
    bytes cleanly (`len=0, err=nil` at EOF) without reopening.
4.  **`DoesNotExist` preconditions surface on `Flush()`, not `NewWriter()`:**
    With `storage.Conditions{DoesNotExist: true}`, `Write()` returns `nil` and
    `codes.FailedPrecondition` surfaces on the first `Flush()`. Check it there
    and fall back to takeover via
    `obj.Generation(attrs.Generation).NewWriterFromAppendableObject(...)`.
5.  **Writer pool memory, content-sniffing, and connection sizing:** Default
    `w.ChunkSize` is **16 MiB** per `Writer`; for idle or small-append pooled
    writers, `256 KiB-1 MiB` cuts heap (note: `<2 MiB` is chattier — 1 request
    per chunk and flush on the last chunk boundary — so keep `≥2 MiB` for bulk
    writes). Set `w.ForceEmptyContentType = true` (or explicit `w.ContentType`)
    to prevent 512-byte content-sniffing interference on small early flushes.
    For objects `>8 MiB`, stream with `io.Copy` + `Flush()`. For high-throughput
    reads, open **multiple separate `MultiRangeDownloader` handles** on
    `option.WithGRPCConnectionPool(N)` + tuned `grpc-go` HTTP/2 windows (a
    single MRD with `WithMin/MaxConnections` serializes on one manager
    goroutine; see `references/line-rate.md`).

## 5. Java (`com.google.cloud:google-cloud-storage`)

*Verified against `com.google.cloud:google-cloud-storage:2.79.0` (gRPC
`1.85.1`).*

```java
Storage storage = StorageOptions.grpc()
    .setAttemptDirectPath(true)
    .setEnableGrpcClientMetrics(false) // omit OTel metrics overhead if unused
    .build().getService();
```

### Critical Out-of-the-Box Pitfalls & Fixes

1.  **`CloseAction` default & `FlushPolicy` buffering:**
    `BlobAppendableUploadConfig.of()` **defaults to
    `CloseAction.CLOSE_WITHOUT_FINALIZING`** (leaving objects unfinalized on
    `channel.close()` unless you set
    `.withCloseAction(CloseAction.FINALIZE_WHEN_CLOSING)` or call
    `channel.finalizeAndClose()`; `channel.closeWithoutFinalizing()` is also
    available). Its default `FlushPolicy` buffers **4 MiB** client-side
    (`minFlushSize=4 MiB`, `maxPendingBytes=16 MiB`), so small `write()` calls
    will not flush automatically - call `channel.flush()` explicitly for
    immediate durability and visibility.
2.  **HTTP `storage.writer()` & `storage.copy()` hard-fail on Rapid:** Default
    HTTP `storage.writer(blobInfo)` uses resumable upload, which Rapid rejects
    (`400: Zonal buckets are incompatible with resumable upload`), and
    `storage.copy()` (`RewriteObject`) fails with `INVALID_ARGUMENT`
    (`Rapid storage class objects do not support rewrite`). Use
    `blobAppendableUpload()` for writes and atomic HNS
    `storage.moveBlob(MoveBlobRequest)` for renames.
3.  **Keep `BlobReadSession` warm per worker thread & pool direct
    `ByteBuffer`s:** `BlobReadSession.readAs(...)` is **not thread-safe for
    concurrent unsynchronized calls** in `v2.79.0` (races in gRPC
    `MessageFramer` with `IllegalStateException`); allocate 1 persistent
    `BlobReadSession` per worker thread (across sharded clients) using
    `ReadProjectionConfigs.asChannel().withRangeSpec(RangeSpec.of(pos, len))` or
    `asFutureBytes()`. Reuse direct `ByteBuffer`s via a borrow/return pool
    (`ConcurrentLinkedQueue<ByteBuffer>`) to avoid aliasing and GC pauses.
4.  **DirectPath uber-JAR gotcha:** `google-cloud-storage:2.79.0` bundles
    `grpc-xds` and `grpc-alts` transitively, **but shaded/uber JARs must merge
    `META-INF/services/*`** (e.g., Maven Shade `ServicesResourceTransformer`) or
    `grpc-xds` providers get clobbered and silently fall back to CloudPath.

## 6. Python (`google-cloud-storage[grpc]` Async gRPC)

*Verified against `google-cloud-storage==3.17.1`, `grpcio==1.85.3`, and
`google-crc32c==1.9.0`.*

Install with `pip install "google-cloud-storage[grpc]"` (plain install omits
`grpcio`; C-extension `google-crc32c` is mandatory). Classes are not re-exported
at the top level - import from `google.cloud.storage.asyncio.*`:
`async_grpc_client.AsyncGrpcClient`,
`async_appendable_object_writer.AsyncAppendableObjectWriter`, and
`async_multi_range_downloader.AsyncMultiRangeDownloader`. `AsyncGrpcClient()`
enables DirectPath by default (`attempt_direct_path=True`); shut down via
`await client.grpc_client.transport.grpc_channel.close()`.

### Critical Out-of-the-Box Pitfalls & Fixes

1.  **Sync HTTP `> 8 MiB` uploads fail on zonal buckets:** Standard
    `storage.Client` `blob.upload_from_*()` switches to JSON resumable upload
    above 8 MiB, which zonal buckets reject with HTTP 400
    (`"Zonal buckets are incompatible with resumable upload."`). Use
    `AsyncAppendableObjectWriter` for all Rapid writes.
2.  **`AsyncAppendableObjectWriter` explicit open & flush:** Call
    `await writer.open()` explicitly (no `async with`). Small `append()` calls
    (`< 16 MiB` default `FLUSH_INTERVAL_BYTES`) do **not** auto-flush - call
    `await writer.flush()` for durable ack and immediate visibility (or
    `simple_flush()` for fire-and-forget). `close()` defaults to
    `finalize_on_close=False` (reopen later with `generation=writer.generation`;
    seal with `await writer.finalize()` or `close(finalize_on_close=True)`).
3.  **`AsyncMultiRangeDownloader` batching & live tailing:** Open via
    `await AsyncMultiRangeDownloader.create_mrd(...)`. `download_ranges()`
    accepts up to **1,000 ranges/call** (internally batched at 100/request) and
    safely multiplexes concurrent `asyncio.gather` calls on one stream without a
    user lock. Unlike Go, `bytes_to_read=0` sends `read_length=0` directly to
    `BidiReadObject` and tails newly flushed bytes on unfinalized objects.
4.  **GIL & `fork()` safety:** Drive concurrency on one `asyncio` event loop
    rather than Python threads. For multi-process workers (e.g., PyTorch
    `DataLoader`), use `spawn` and create `AsyncGrpcClient` inside each worker -
    **never share a gRPC channel across `fork()`**. For PyTorch/Ray/Dask/HF,
    prefer `gcsfs` `v2026.10.1+` (`references/connectors.md`).

## 7. Rust (`google-cloud-storage`)

*Verified against `google-cloud-storage 1.22.0` (`googleapis/google-cloud-rust`,
`tonic` + `rustls`).*

Always pass bucket names in resource format: `"projects/_/buckets/{bucket}"`
(not bare bucket names or `gs://` URIs).

### Critical Out-of-the-Box Pitfalls & Fixes

1.  **Appendable writes require an unstable `RUSTFLAGS` cfg:**
    `AppendableObjectWriter` is not yet stabilized; compile with
    `RUSTFLAGS="--cfg google_cloud_unstable_storage_bidi"` (Cargo feature
    `unstable-stream` alone does **not** enable it). Methods:
    `open_appendable_object(bucket, obj).send().await` (or `.send_and_append`),
    `reopen_appendable_object(bucket, obj, generation).send().await`,
    `append(chunk)`, `flush() -> Result<i64>` (persists without finalizing),
    `close() -> Result<i64>` (flushes & closes without finalizing), and
    `finalize() -> Result<Object>`.
2.  **Keep & coalesce `ObjectDescriptor` across reads (stable API):**
    `open_object(bucket, obj).send().await` (or 1-RTT cold open+read
    `.send_and_read(ReadRange::segment(off, len))`) is stable, and both
    `ReadRange::segment(off, len)` and `ReadRange::offset(off)` live-tail newly
    flushed bytes on unfinalized objects. Dropping the descriptor closes the
    stream. Cache `Arc<ObjectDescriptor>` behind `tokio::sync::OnceCell` (e.g.,
    `DashMap<String, Arc<OnceCell<Arc<ObjectDescriptor>>>>`) to coalesce cold
    opens, and pipeline `read_range` futures with `try_join_all`. For engines
    built on Apache Arrow `object_store`, wrap `object_store::gcp` and override
    `get_opts`/`get_ranges` with cached `ObjectDescriptor`s.
3.  **No DirectPath / xDS / ALTS yet (CloudPath subchannel tuning):**
    `google-cloud-rust` currently uses pure Rust `tonic` + `rustls` over
    CloudPath (persistent gRPC streams still beat HTTP REST). Explicitly tune
    `Storage::builder().with_grpc_subchannel_count(N)` (defaults to
    `available_parallelism()`, which can over-allocate on large hosts or
    under-allocate on small ones).
4.  **Tokio executor hygiene:** Run a multi-threaded Tokio runtime matched to
    physical cores and offload synchronous compression/CRC work off async
    executor threads.

## Documentation

-   [Read and append to objects in zonal buckets (C++, Go, Java, Python, Rust)](https://cloud.google.com/storage/docs/rapid/use-objects-in-zonal-buckets)
-   [C++ `google-cloud-cpp` Storage Async Client](https://cloud.google.com/cpp/docs/reference/storage/latest)
-   [Go `cloud.google.com/go/storage`](https://pkg.go.dev/cloud.google.com/go/storage)
-   [Java `google-cloud-storage`](https://cloud.google.com/java/docs/reference/google-cloud-storage/latest/overview)
-   [Python `google-cloud-storage`](https://cloud.google.com/python/docs/reference/storage/latest)
-   [Rust `google-cloud-storage` (`docs.rs`)](https://docs.rs/google-cloud-storage/latest/google_cloud_storage/)
