# Rapid-Native Architecture Patterns

*How to redesign storage engines, WALs, streaming systems, and AI pipelines to
unlock 10×–80× lower latency and dramatically lower cost on Rapid Bucket.*

## Pattern Selection Table

Workload / Goal                                                            | Recommended Pattern                                          | Key Mechanism
:------------------------------------------------------------------------- | :----------------------------------------------------------- | :------------
Streaming broker / high-frequency batch ingestion (e.g., Kafka-compatible) | **Open-File Append + Pre-Opened Writer Pool**                | Never close/finalize on the critical path; pull pre-opened writers from a background pool; `Flush()` for ~1–2 ms durability
Database WAL / OLTP commit log (1-AZ or high throughput)                   | **Group-Commit Log + Async Pre-Open Rotation**               | Batch `B=4..64` records per `Flush()`; pre-open next segment at 75% capacity; finalize old segment asynchronously
Zone-fault-tolerant (3-AZ) WAL without Kafka/etcd                          | **Multi-Zone Quorum WAL + Regional CAS Control Plane**       | Replicate appends to 3 zonal buckets (commit on 2-of-3 acks); keep 1 regional GCS object off the hot path for epoch CAS fencing
MVCC / versioned key-value or artifact store                               | **Multi-Log Separation + SYNC Torn-Record Recovery**         | Separate `generations.wal`, `index.log` (small inline payloads), and `data.log` (large blobs); zero `LIST` calls; self-verifying `SYNC` markers on takeover
AI/ML training, inference, RLHF, data loading & vector serving             | **AI/ML Workload Patterns** (`references/ai-ml-patterns.md`) | Model weight loading & multi-LoRA, L3 KV-cache, distributed checkpointing, async RLHF tailing, sharded data loading, and vector/ANN serving (connector vs. SDK trade-offs)
Cold-data cost reduction, regional durability, or hot/cold tiering         | **Tier-Out / Delete & DIY Rehydration**                      | Expire via OLM `Delete`, offload cold segments to regional GCS (STS / `gcloud` / async worker), and rehydrate back into Rapid on cache miss with singleflight dedup
Live video / telemetry / log streaming (low time-to-glass)                 | **Frame/Record Appends + Live Tailing**                      | Append video frames / CMAF chunks or log records to unfinalized objects + `Flush()`; tail over open `BidiReadObject` handles without waiting for full segment closure

--------------------------------------------------------------------------------

## Pattern 1: Long-Lived Unfinalized Files & Pre-Opened Writer Pools

**The Trap:** Traditional object-storage brokers create a new object, write a
batch, and close/finalize it on every produce flush. On zonal buckets, object
creation (`NewWriter` + first metadata round-trip) and finalization traverse the
metadata control plane (~30–80 ms each), completely masking Rapid's sub-ms data
plane.

**The Fix (up to ~40× latency reduction):**

1.  **Keep files open and unfinalized on the hot path.** Call `Flush()` to
    persist each batch (~1–2 ms). Flushed bytes on unfinalized Rapid objects are
    **immediately readable** by consumers without closing or finalizing.
2.  **Maintain a background pool of pre-opened appendable writers:**
    -   **Force an initial `Flush()` inside the pool before marking a writer
        ready:** In most SDKs (e.g., Go `NewWriter()`), writer construction is
        lazy — the ~30–80 ms object-creation/metadata RTT does not occur until
        the first `Flush()`. Issuing an initial empty or header `Flush()`
        out-of-band in the pool is what actually moves creation off the critical
        path.
    -   **Use multiple concurrent refill workers + generated object names:**
        Because each pre-create + initial `Flush()` takes ~30–80 ms, a single
        refill worker caps at ~12–30 new objects/s. Run concurrent refill
        workers feeding a bounded queue with backpressure, assign generated/UUID
        object names recorded in your metadata index, and clean up unused
        pre-created objects on shutdown or TTL expiry.
3.  **Move `Close()` stream teardown off the foreground path:** Even with
    finalization disabled (`FinalizeOnClose = false`), treat `Flush()` as the
    foreground commit boundary and hand `Close()` (and optional async
    finalization) to a background worker so stream teardown never adds latency
    to the hot path.
4.  **Record byte offsets in your metadata/index** so consumers issue exact
    range reads over persistent `BidiReadObject` streams.

--------------------------------------------------------------------------------

## Pattern 2: Group-Commit WAL & Zero-Spike Segment Rotation

When building a database write-ahead log on Rapid Bucket:

1.  **Group-commit batching:** Coalesce concurrent transaction commits into a
    single `Write()` + `Flush()` (or a single payload-bearing flush).
    -   `B=4` to `B=16` preserves sub-millisecond co-located median latency
        (~0.6–0.7 ms) while slashing flush cost 4×–15×.
    -   `B=64` reaches ~380k+ appends/s across 8 streams at ~1.3 ms p50 and ~50×
        lower flush cost per record.
2.  **Scale throughput with multiple independent streams:** A single synchronous
    stream is bounded by `1 / RTT` flushes/s (~1,000–1,600 flushes/s
    co-located). Partition WAL streams (e.g., 1 stream per worker or shard) and
    drive them asynchronously to scale to hundreds of thousands of appends/s.
3.  **Eliminate rotation latency spikes:**
    -   **Pre-open** segment `N+1` asynchronously when segment `N` reaches ~75%
        of target segment size (`S_seg`).
    -   **Finalize** segment `N` asynchronously in the background after
        switching writes to segment `N+1` (avoids ~60–200 ms synchronous
        rotation stalls on the foreground commit path).
    -   Clean up any unused pre-opened segment on graceful shutdown.

--------------------------------------------------------------------------------

## Pattern 3: Zone-Fault-Tolerant (3-AZ) WAL via Multi-Zone Quorum

A single Rapid Bucket has a 1-AZ failure domain. To survive an entire zone
outage **without** running StatefulSets of Kafka, BookKeeper, or etcd:

1.  **Data plane (hot path):** Provision 3 zonal buckets in 3 distinct zones of
    the same region (e.g., `us-central1-a`, `-b`, `-c`).
2.  **Quorum commit:** Replicate each log append concurrently to all 3 zonal
    buckets; report the write committed as soon as a **strict majority (2 of
    3)** acknowledge `Flush()`. In-region commit latency stays around ~1.7 ms
    p50 / ~2.7 ms p99 — faster than synchronously replicated regional block
    storage.
3.  **Control plane (cold path only):** Store writer lease / epoch metadata in a
    **single regional GCS object** using conditional compare-and-swap
    (`IfGenerationMatch`). Keep this regional object completely off the commit
    hot path — touch it only on leader election or failover.
4.  **Failover & fencing:** On leader failover, advance the epoch in the
    regional CAS object, then take over / seal the previous epoch's zonal log
    segments using Rapid's single-writer takeover semantics.

--------------------------------------------------------------------------------

## Pattern 4: Multi-Log MVCC Store with Torn-Record Recovery

When replacing a stateless object-per-commit + `LIST`-for-head architecture
(which hits ~80–130 ms writes and ~30–43 ms `LIST`s):

1.  **Split hot metadata from large cold blobs across 3 appendable objects:**
    -   `generations.wal`: Tiny framed records (`gen -> manifestHash`). Tailed
        on open `BidiReadObject` stream (~1–1.5 ms cross-node head lookup, zero
        `LIST` calls).
    -   `index.log`: Artifact index + **inline** small payloads (`<= 64 KiB`,
        e.g., manifests or metadata entries) and `(offset, length, crc32c)`
        pointers for large payloads.
    -   `data.log`: Raw streamed bytes of large artifacts (`> 64 KiB`, e.g.,
        large data blobs or checkpoints). **Why separate:** Fresh nodes
        cold-starting never scan `data.log` to resolve HEAD, keeping cold-start
        latency flat regardless of total dataset size.
2.  **Self-framing records + `SYNC` markers for crash/torn-write recovery:**
    -   Frame every WAL/index record with:
        `Magic (4B) | Type (1B) | BodyLen (4B) | CRC32C (4B) | Body`.
    -   **Rule 1 (Readers):** Never skip an incomplete or corrupt tail on your
        own (a live writer may still be flushing). Stop advancing the cursor at
        the last valid record.
    -   **Rule 2 (Takeover writer):** On writer takeover (using the exact
        persisted offset returned by Rapid), prepend a `SYNC` record whose body
        embeds its own exact byte offset and CRC32C. Readers encountering a
        truncated record followed by a valid `SYNC` record whose embedded offset
        matches its file position resynchronize cleanly.
3.  **Multi-node fencing & caveats:**
    -   Rapid enforces single-writer exclusivity on takeover (`~115 ms` failover
        cost). Route writes for a given entity/partition to a primary writer to
        avoid ping-ponging takeovers.
    -   **Hot single-object read fan-in:** If dozens of concurrent readers tail
        the exact same hot log object on one shared stream, coalesce concurrent
        tail probes (`singleflight`) and/or open multiple read streams per hot
        object.
    -   **Compaction & tiering:** Periodically roll over and compact `index.log`
        and `generations.wal` into checkpoint segments so cold-start tail time
        stays bounded; asynchronously tier cold blobs to regional GCS Standard.

--------------------------------------------------------------------------------

## Pattern 5: Hot/Cold Tiering, Deletion & DIY Rehydration

Because zonal buckets are single-zone (99.9% SLA) and priced for
high-performance hot storage, moving cold data to a regional GCS bucket
(Standard, Nearline, Coldline, or Archive) both **reduces storage cost** and
**increases availability/durability** — while deleting obsolete segments
eliminates storage cost altogether.

### Choosing a Tier-Out or Deletion Mechanism

Mechanism                                      | Best For                                                                                            | Key Operational Notes
:--------------------------------------------- | :-------------------------------------------------------------------------------------------------- | :--------------------
**Object Lifecycle Management (OLM `Delete`)** | Zero-code TTL expiration of old WAL segments, scratch checkpoints, or abandoned unfinalized objects | `SetStorageClass` is **unsupported** on zonal buckets; use OLM strictly for automated deletion.
**Storage Transfer Service (STS)**             | Scheduled or event-driven bulk offloading from Rapid to a regional bucket                           | Supports deleting source objects after verified copy. STS snapshots unfinalized objects and finalizes the destination copy — scope transfers to rotated/cold prefixes so actively written objects are not copied mid-stream.
**`gcloud storage cp --daisy-chain`**          | Ad-hoc, batch-job, or CI/CD end-of-stage offloading                                                 | `--daisy-chain` is mandatory (bare `cp` and `rsync` fail with HTTP 400 `Rapid storage class objects do not support rewrite`, and `rsync` has no `--daisy-chain`); then `gcloud storage rm` from Rapid.
**Custom application async worker**            | Apps that own compaction/rotation (WALs, MVCC stores, checkpoint managers)                          | Replicate rotated segments to a regional bucket in the background, update metadata/manifests once durable, then delete from Rapid.

### DIY Bidirectional Tiering (Tier Out & Rehydrate Back Into Rapid)

When a workload needs Rapid latency/throughput for its active working set,
regional GCS cost/availability for cold history, **and** the ability to pull
cold data back into Rapid if it becomes hot again:

1.  **Two-bucket layout (hot Rapid + canonical regional):** Mirror object keys
    between a Rapid Bucket (hot tier) and a regional GCS bucket (cold/canonical
    tier), optionally tracked in a lightweight manifest/index (`HOT`, `COLD`,
    `BOTH`).
2.  **Write & async tier-out:** Write hot data to Rapid (`Flush()` unfinalized
    for ~1–2 ms commits). Replicate rotated or completed segments asynchronously
    to the regional bucket (via background worker or STS).
3.  **Safe eviction:** Delete a segment from Rapid only **after** confirming it
    is durable in the regional bucket (or set an OLM `Delete` TTL safely beyond
    your worst-case replication lag).
4.  **Read-through & on-demand rehydration:**
    -   Read from Rapid first.
    -   On `NOT_FOUND` (cold miss), serve the immediate read from the regional
        bucket while asynchronously copying the object back into Rapid (or
        rehydrate synchronously before serving repeated reads on that object).
    -   **Prevent rehydration stampedes & races:** Deduplicate concurrent
        rehydration requests for the same key (`singleflight` or lease), write
        rehydrated objects with `DoesNotExist` (`IfGenerationMatch=0`) so they
        never clobber a newer hot write, and enforce a minimum residency window
        before re-evicting to prevent hot/cold thrashing.

--------------------------------------------------------------------------------

## Pattern 6: Live Log & Video Streaming (Low "Time to Glass")

**The Trap:** On traditional object storage, live video packagers (LL-HLS /
LL-DASH / CMAF) and log shippers must buffer an entire multi-second segment or
batch, upload and finalize it as a new immutable object, and wait for consumers
to poll manifests or `LIST` prefixes — baking multi-second latency into
end-to-end "time to glass".

**The Rapid-Native Fix (sub-second to millisecond time-to-glass):**

1.  **Append at frame, chunk, or record granularity:** Keep each active stream
    object (or rolling segment, up to 5 TiB) **open and unfinalized**. Append
    individual video frames / CMAF chunks (`moof`+`mdat`) or framed log records
    and call `Flush()` (~1–2 ms durability & immediate visibility) instead of
    waiting for a full multi-second segment to close.
2.  **Tail live over persistent `BidiReadObject` streams:** Downstream
    transcoders, origin servers, or log consumers keep read handles open and
    tail from their last known byte offset (pass an explicit positive chunk
    length in Go `MultiRangeDownloader`; set `metadata-cache.ttl-secs: 0` if
    tailing over `gcsfuse`). Consumers receive new frames/records milliseconds
    after `Flush()` with zero `LIST` calls and zero segment-finalization delay.
3.  **Self-delimiting framing + seek index:** Use self-delimiting frames (e.g.,
    length-prefixed records or CMAF boxes) so tailing readers stop cleanly at
    frame boundaries without choking on in-flight writes. For DVR seek / time
    scrubbing, append `(timestamp -> byte_offset)` entries to a companion index
    object.
4.  **High fan-out & DVR/VOD retention:** When many viewers/consumers follow one
    hot stream, coalesce tail reads in an origin/relay tier (or pool read
    handles with `singleflight`) rather than opening thousands of direct readers
    per object. For DVR expiry or VOD archival, combine with Pattern 5 (OLM
    `Delete` or async copy to regional GCS).

--------------------------------------------------------------------------------

## Stream Recovery, Disconnects & Writer Takeover

Long-lived `BidiWriteObject` and `BidiReadObject` streams will occasionally
disconnect or encounter writer fencing in production. Handle both cleanly:

1.  **Transient disconnect on an appendable writer:** Reopen the same object
    generation using your SDK's takeover/reopen API (e.g., Go
    `NewWriterFromAppendableObject`, Rust `reopen_appendable_object`, C++
    `ResumeAppendableObjectUpload(BucketName, object_name, generation)`), read
    the **exact persisted offset** acknowledged by Rapid, and resume appending
    from that offset (discarding or re-sending any unacknowledged tail buffer).
2.  **Fenced writer (`FAILED_PRECONDITION` / `ABORTED`):** Rapid revokes an
    existing write stream immediately when another writer takes over the object.
    **Never blindly retry takeover in a tight loop** — verify leadership/lease
    ownership first (e.g., via regional CAS epoch) to avoid ping-ponging ~115 ms
    takeovers between two active nodes.
3.  **Crash recovery on self-framed logs:** After a writer crash, the takeover
    writer should emit a self-verifying `SYNC` record embedding its exact
    persisted offset so tailing readers can safely resynchronize past any torn
    unflushed bytes.
4.  **Read stream disconnect:** Reopen the `BidiReadObject` handle
    (`ObjectDescriptor` / `MultiRangeDownloader` / `BlobReadSession`) and resume
    reading from the last committed byte offset; no data is lost.

## Documentation

-   [Cloud Storage Rapid Bucket overview](https://cloud.google.com/storage/docs/rapid/rapid-bucket)
-   [Read and append to objects in zonal buckets](https://cloud.google.com/storage/docs/rapid/use-objects-in-zonal-buckets)
