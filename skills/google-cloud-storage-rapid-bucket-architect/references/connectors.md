# Connectors on Rapid Bucket (gcsfuse, gcsfs, Hadoop/Spark)

*All major GCS connectors are Rapid-enabled, but each has distinct
out-of-the-box defaults and version gates that can silently fall back to HTTP,
disable caching, or trigger control-plane stalls if misconfigured.*

## Connector Quick-Reference Table

Connector                          | Min Recommended Rapid Version                                  | Key Rapid Default / Behavior                                                                                                                 | Primary Bottleneck to Watch For
:--------------------------------- | :------------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------- | :------------------------------
**Cloud Storage FUSE (`gcsfuse`)** | `v3.13.0+` (verified `v3.13.1`; GKE CSI `1.35.0-gke.3047001+`) | Auto-detects zonal buckets: enables `file-system.enable-kernel-reader: true`, `enable-rapid-appends: true`, `finalize-file-for-rapid: false` | `--cache-dir` silently caches 0 bytes unless `file-system.enable-kernel-reader: false`; `open('a')+close()` loops hit `429`s (keep FD open + `fsync()`)
**`gcsfs` (`fsspec` / Python AI)** | `v2026.10.1+` (`<v2026.3.0` falls back to HTTP REST)           | Auto-routes Rapid & HNS buckets through `ExtendedGcsFileSystem` over async gRPC (`finalize_on_close=False` by default)                       | Unfinalized objects bypass `MRDPoolCache`; cold `dircache` adds ~20 ms HTTP `_info()`; `max_mrd_pool_cache_queue_size` defaults to `8`; not `fork()`-safe
**Hadoop / Spark GCS Connector**   | `v4.0.10+` (verified `v4.0.11`; **no `v3.x`** supports bidi)   | **Defaults to `HTTP_API_CLIENT`, `fs.gs.bidi.enable=false`, `fs.gs.grpc.write.enable=false`**                                                | Must set `STORAGE_CLIENT` + `fs.gs.bidi.enable=true` + **`fs.gs.grpc.write.enable=true`** (writes hard-fail with HTTP 400 without it)

--------------------------------------------------------------------------------

## 1. Cloud Storage FUSE (`gcsfuse`) on Rapid Bucket

*Recommended minimum: `gcsfuse v3.13.0+` (verified `v3.13.1`, incorporating gRPC
read-stall retries, Rapid read cancellation fixes, and streaming-write CPU
fixes).* For general FUSE fit-gating and GKE CSI deployment, see
`google-cloud-storage-fuse`. On zonal buckets, `gcsfuse` auto-detects
`bucket-type: zonal` via `GetStorageLayout` and applies zonal defaults
(`file-system.enable-kernel-reader: true`, `max-read-ahead-kb: 16384`,
`enable-rapid-appends: true`, `finalize-file-for-rapid: false`), routing zonal
data reads over gRPC DirectPath even if `client-protocol` is left at default.
Watch for five critical behaviors:

1.  **Silent `file-cache` bypass trap (`file-system.enable-kernel-reader`):**
    -   `file-system.enable-kernel-reader: true` (default on Rapid) is
        **incompatible** with `file-cache` and buffered reads.
    -   **Critical caveat:** Passing `--cache-dir=/path` on a Rapid mount
        *without* `file-system.enable-kernel-reader: false` logs an unlimited
        cache size and then **silently caches 0 bytes** (no warning or error).
    -   *When to override:* For repeated re-reads or random range-read workloads
        (e.g., multi-epoch ML training, Parquet, SQLite on Local SSD),
        explicitly set `file-system.enable-kernel-reader: false` and
        `file-cache.cache-file-for-range-read: true` (defaults to `false`).
2.  **Keep FDs open + `fsync()` (never `open('a') + close()` in a loop):**
    -   Closing a file leaves the object **unfinalized** by default
        (`finalize-file-for-rapid: false`), and `os.fsync()` on an open FD
        executes a durable `BidiWriteObject.Flush()` (~1–2 ms) that is
        immediately visible to other mounts (unlike Standard GCS, where
        `fsync()` buffers locally until `close()`).
    -   **Trap:** Even with `enable-rapid-appends: true`, repeatedly calling
        `open('a') + write + close()` on the same file hits per-object metadata
        rate limits (`429 ResourceExhausted`, 4–7 s stalls). Keep one FD open
        and call `os.fsync()`. Never combine `enable-streaming-writes: false`
        with `finalize-file-for-rapid: true` on append workloads (turns every
        `fsync()` into a full object rewrite, ~300×+ slower).
3.  **Cross-mount live tailing (`metadata-cache`):**
    -   Default `metadata-cache.ttl-secs: 60` can return stale `0`-byte `stat()`
        sizes on reader mounts tailing an actively flushed file. Set
        `metadata-cache.ttl-secs: 0` (and `negative-ttl-secs: 0`) on live-tail
        reader mounts.
4.  **Explicit gRPC + streaming writes:**
    -   Set `gcs-connection.client-protocol: grpc` explicitly for metadata and
        consistency alongside `write.enable-streaming-writes: true` (default in
        v3.0+).
5.  **No `--implicit-dirs` needed:**
    -   Zonal buckets enforce Hierarchical Namespace (HNS), so directories and
        prefixes uploaded via `gcloud storage cp` appear natively with O(1)
        atomic renames (no flat-bucket `--implicit-dirs` overhead).
    -   For 100–200 Gbps bulk reads (`grpc-conn-pool-size: 64`, `mrd.pool-size`
        scaling, and `--experimental-o-direct` + `io_uring` for single-file
        reads), see `references/line-rate.md` §3.6.

Example `gcsfuse` config for Rapid with `file-cache` (omit the `file-system` /
`file-cache` blocks to keep the default kernel reader for pure sequential
scans):

```yaml
cache-dir: /path/to/local-ssd
gcs-connection:
  client-protocol: grpc
file-system:
  enable-kernel-reader: false
file-cache:
  max-size-mb: -1
  cache-file-for-range-read: true
  enable-parallel-downloads: true
write:
  enable-streaming-writes: true
  enable-rapid-appends: true
  finalize-file-for-rapid: false
```

--------------------------------------------------------------------------------

## 2. `gcsfs` (`fsspec` - PyTorch, Ray Data, Dask, Hugging Face)

`gcsfs` (`v2026.10.1+` recommended for zonal short-read truncation, close
deadlock, and `AdaptiveReadaheadCache` event-loop fixes) auto-activates
**`ExtendedGcsFileSystem`** (`GCSFS_EXPERIMENTAL_ZB_HNS_SUPPORT` defaults to
`"true"` on import) and routes Rapid and HNS buckets over `AsyncGrpcClient`,
`AsyncAppendableObjectWriter`, and `AsyncMultiRangeDownloader`.

### Out-of-the-Box Pitfalls & Optimizations

1.  **Check your `gcsfs` version:** Versions prior to `2026.3.0` fall back to
    stateless HTTP REST, losing Rapid's sub-ms latency and appendable writes.
2.  **`finalize_on_close=False` read cliff for static datasets:** Like
    `gcsfuse`, `ExtendedGcsFileSystem` defaults to `finalize_on_close=False`.
    However, unfinalized objects (`timeFinalized is None`) **bypass
    `MRDPoolCache`** and open a brand-new `BidiReadObject` stream on every read
    (adding ~20-45 ms per read and `GOAWAY` stream churn under concurrency).
    *Fix:* Pass `GCSFileSystem(finalize_on_close=True)` when writing
    write-once/read-many ML datasets (Zarr, Parquet, WebDataset, checkpoints).
3.  **Prime `dircache` to avoid per-read HTTP metadata GETs:**
    `MRDPoolCache.get()` invokes `await fs._info()` on every `_cat_file()` /
    `_cat_ranges()` call. With a cold `dircache`, each read pays an ~20 ms HTTP
    metadata GET before reaching gRPC. *Fix:* For static read-heavy datasets,
    prime `dircache` once on startup with `fs.ls(shard_dir, detail=True)` (or
    `fs.find(..., detail=True)` plus parent `ls`).
4.  **Tune `MRDPoolCache` for `cat_ranges` (or use `AsyncMultiRangeDownloader`
    directly):** `ExtendedGcsFileSystem` inherits `AsyncFileSystem._cat_ranges`,
    which fans out `N` concurrent `_cat_file()` calls (each borrowing an MRD
    from `MRDPoolCache`; passing `max_gap` raises `NotImplementedError`).
    Default pool limits (`mrd_pool_cache_size=16`,
    `max_mrd_pool_cache_queue_size=8`, `DEFAULT_GCSFS_CONCURRENCY=4`) force
    batches wider than `8` to open fresh ~30-50 ms streams on every batch.
    *Fix:* Size `mrd_pool_cache_size >= hot_shard_count` and
    `max_mrd_pool_cache_queue_size >= batch_concurrency`. For maximum
    multi-range density on a single hot shard, call
    `AsyncMultiRangeDownloader.download_ranges(...)` directly on one open stream
    (via `await fs._get_grpc_client()`).
5.  **Multiprocessing (`fork` safety) & `fsspec` instance-cache trap:** Forking
    after instantiating `ExtendedGcsFileSystem` triggers gRPC `fork_posix.cc`
    warnings and raises `RuntimeError: This class is not fork-safe`. Use `spawn`
    and instantiate `GCSFileSystem()` inside each worker. Always pass
    **`skip_instance_cache=True`** when binding
    `GCSFileSystem(asynchronous=True, loop=...)` to custom/worker event loops to
    prevent silent HTTP fallback or `RuntimeError: Event loop is closed`.
6.  **Escape hatch (debugging only):** If you hit a regression in
    `ExtendedGcsFileSystem`, set `GCSFS_EXPERIMENTAL_ZB_HNS_SUPPORT=false`
    *before* importing `gcsfs` to revert to the legacy HTTP implementation while
    filing a bug.

--------------------------------------------------------------------------------

## 3. Hadoop / Spark GCS Connector (`gcs-connector`)

*Recommended minimum: `com.google.cloud.bigdataoss:gcs-connector:4.0.10+`
(`gcs-connector-4.0.x-shaded.jar`, dropping the legacy `hadoop3-` artifact
prefix; verified on `v4.0.11`, incorporating Bidi Read fast-fail, Bidi Bulk
Open, and Vectored IO gRPC fixes). **No `v3.x` release supports
`fs.gs.bidi.enable`.***

**Critical out-of-the-box traps:** Even on a Rapid Bucket, `gcs-connector`
defaults to `HTTP_API_CLIENT`, `fs.gs.bidi.enable=false`, and
`fs.gs.grpc.write.enable=false`. Without `fs.gs.grpc.write.enable=true`,
`GoogleCloudStorageClientImpl.create()` short-circuits to HTTP resumable upload
*before* checking `isBidiEnabled()` and **hard-fails every Rapid write with HTTP
400 (`"Zonal buckets are incompatible with resumable upload."`)**.

### Required Rapid Configuration (`core-site.xml` / Spark `--conf`)

Property                            | Recommended Value                                       | Why
:---------------------------------- | :------------------------------------------------------ | :--
`fs.gs.client.type`                 | `STORAGE_CLIENT`                                        | Switches from legacy `HTTP_API_CLIENT` to the gRPC-backed Java Storage client.
`fs.gs.bidi.enable`                 | `true`                                                  | Enables `BidiReadObject` / `BidiWriteObject` streaming for zonal buckets (default `false`).
`fs.gs.grpc.write.enable`           | `true`                                                  | **Mandatory for Rapid writes** (default `false`; omitting it causes HTTP 400 resumable-upload failures even with `fs.gs.bidi.enable=true`).
`fs.gs.grpc.directpath.enable`      | `true`                                                  | Defaults to `true` under `STORAGE_CLIENT`; set explicitly for clarity on co-located GCE/Dataproc VMs.
`fs.gs.storage.client.cache.enable` | `true` (`false` when sharding `FileSystem`s in one JVM) | Shares one gRPC `Storage` client across `FileSystem`s (default `false`), avoiding repeated xDS setup; set `false` with `fs.gs.impl.disable.cache=true` to shard `FileSystem`s inside one JVM (`references/line-rate.md` §3.8).
`fs.gs.bidi.thread.count`           | `16`-`32` (`64` for line-rate scans)                    | Thread pool size reading individual ranges into the bidi channel buffer (default `16`; see `references/line-rate.md` §3.8).
`fs.gs.bidi.cache.max.size`         | `>= active file count` (e.g. `512`)                     | Open `BlobReadSession` cache size (default `100`; too small causes stream thrashing on multi-hundred-file Parquet scans).

Example Spark submit flags:

```bash
spark-submit \
  --jars gcs-connector-4.0.11-shaded.jar \
  --conf spark.hadoop.fs.gs.client.type=STORAGE_CLIENT \
  --conf spark.hadoop.fs.gs.bidi.enable=true \
  --conf spark.hadoop.fs.gs.grpc.write.enable=true \
  --conf spark.hadoop.fs.gs.grpc.directpath.enable=true \
  --conf spark.hadoop.fs.gs.storage.client.cache.enable=true \
  --conf spark.hadoop.fs.gs.bidi.thread.count=32 \
  --conf spark.hadoop.fs.gs.bidi.cache.max.size=512 \
  --conf spark.hadoop.fs.gs.implicit.dir.repair.enable=false \
  --conf spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version=2 \
  ...
```

### Spark/Hadoop Tuning Tips & Pitfalls on Rapid

-   **Parquet / ORC vectorized reads (`fadvise` is ignored):** When
    `fs.gs.bidi.enable=true`, `fs.gs.inputstream.fadvise`,
    `fs.gs.fadvise.request.track.count`, `fs.gs.inputstream.inplace.seek.limit`,
    `fs.gs.vectored.read.threads`, and
    `fs.gs.vectored.read.merged.range.max.size` are **all ignored**. Instead,
    Parquet's `parquet.hadoop.vectored.io.enabled=true` calls
    `GoogleCloudStorageBidiReadChannel.readVectored()` directly - tune
    `fs.gs.bidi.thread.count`, `fs.gs.bidi.cache.max.size`,
    `fs.gs.bidi.cache.expire.sec` (default `600`), and
    `fs.gs.bidi.client.timeout` (default `30`, in seconds — bare integer, no
    unit suffix; raise if cold `BlobReadSession` setup times out).
-   **Finalization default (`fs.gs.bidi.finalize.on.close`):** Defaults to
    `false` (objects remain unfinalized on close); set `true` if downstream
    consumers, lifecycle rules, or cross-tier jobs require finalized objects.
-   **Committers & HNS folder optimization caveat:** Default
    `FileOutputCommitter` v1 with `fs.gs.implicit.dir.repair.enable=true` logs
    noisy `FileAlreadyExistsException` warnings and is slow; set
    `fs.gs.implicit.dir.repair.enable=false` and
    `mapreduce.fileoutputcommitter.algorithm.version=2`. Avoid blindly enabling
    `fs.gs.hierarchical.namespace.folders.optimization.enable=true` (default
    `false`): while it speeds up v1 commits, its extra HNS folder RPCs can
    regress multi-hundred-file Parquet listing/scans by ~2×. Batch-writing many
    small Parquet files remains control-plane-bound, so Rapid's biggest Spark
    wins are on columnar analytical reads and unblocking zonal writes.
-   **Verify DirectPath on Dataproc:** Co-locate Dataproc in the **same zone**
    as the Rapid Bucket with an attached VM service account (ALTS) and egress
    open to `34.126.0.0/18` and `2001:4860:8040::/42`.

## Documentation

-   [Cloud Storage FUSE with Rapid Bucket](https://cloud.google.com/storage/docs/gcsfuse-quickstart-mount-bucket)
-   [`gcsfs` Documentation (`ExtendedGcsFileSystem`)](https://gcsfs.readthedocs.io/en/latest/)
-   [Cloud Storage Connector for Hadoop (`gcs-connector`)](https://github.com/GoogleCloudDataproc/hadoop-connectors/tree/master/gcs)
