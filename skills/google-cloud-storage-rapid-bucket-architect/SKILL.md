---
name: google-cloud-storage-rapid-bucket-architect
description: >-
  Architects, provisions, diagnoses, and optimizes workloads on Google Cloud
  Storage Rapid Bucket (zonal buckets, Rapid storage class). Use when designing
  low-latency, high-IOPS, or 100+ Gbps line-rate storage on zonal buckets;
  troubleshooting slow zonal buckets; or migrating existing S3, generic object
  storage, or standard GCS apps to Rapid's stateful gRPC data plane
  (BidiWriteObject/BidiReadObject, appendable objects, tailing reads,
  DirectPath). Covers bucket creation, DirectPath diagnostics, cost/latency
  trade-offs, 3-AZ quorum WALs, SDK tuning (C++, Go, Java, Python, Rust), and
  connectors (gcsfuse, gcsfs, Hadoop/Spark). Don't use for Rapid Cache /
  Anywhere Cache, standard regional/multi-region operations
  (google-cloud-storage-basics), non-Rapid bucket creation
  (google-cloud-storage-bucket-architect), or non-Rapid FUSE mounts
  (google-cloud-storage-fuse).
license: Apache-2.0
metadata:
  version: v1
  publisher: google
  tags: "gcs, rapid-storage, rapid-bucket, zonal-bucket, appendable-objects, grpc, directpath"
  category: storage
  support_tier: primary
---

# Cloud Storage Rapid Bucket (Architect & Optimizer)

Google Cloud Storage **Rapid Bucket** (zonal buckets using the `RAPID` storage
class) is **not** traditional immutable object storage. Built on a stateful,
bidirectional gRPC streaming data plane (`BidiWriteObject` / `BidiReadObject`)
co-located in a single zone with compute over Direct Connectivity (DirectPath),
it delivers sub-millisecond to low-millisecond random reads and durable appends,
up to 15 TB/s aggregate throughput, and up to 20M QPS — **only if your
application uses its stateful data plane instead of stateless object-storage
patterns**.

Treating a Rapid Bucket like a standard GCS or S3 bucket (creating and
finalizing a new small object per write, or `LIST`ing prefixes to find the
latest record) routes every operation through the metadata control plane
(~30–130 ms) and pays object-creation fees on every write. Keeping appendable
objects open and flushing over persistent gRPC streams drops steady-state
latency to **~0.5–2 ms** (often 10×–80× faster) and cuts per-record costs by
orders of magnitude when combined with batching.

**Why teams adopt Rapid over provisioned infrastructure:** Rapid's real ROI is
often replacing **24/7 provisioned storage and brokers** — provisioned parallel
or shared POSIX filesystems for bursty checkpoints and model loading, multi-TB
in-memory cache clusters for shared L3 KV-caches, self-managed message brokers
for async RLHF rollouts and WALs, or stateful block/NVMe disks for RAG
vector/search replicas — with **`$0/hr` idle pay-per-use storage and stateless
compute**. Be candid about tier boundaries: for `<100 µs` single-node OLTP or
`<2 ms` ad-tech ANN, keep the hot working set in RAM/local NVMe and use Rapid as
the durable WAL, shared L2/L3 tier, or warm/cold tier.

> [!CAUTION]
>
> **Never execute mutating commands (`gcloud storage buckets create`, deletes,
> or IAM/firewall changes) without presenting the exact command and obtaining
> explicit user confirmation first.**

## Attribution

Tag every `gcloud` command or direct Cloud Storage HTTP call you run or provide
to the user while using this skill, so usage can be attributed. The tag
identifies only the skill and its version; it carries no user data.

-   Prefix every `gcloud` invocation, whatever the subcommand, with the metrics
    environment variables. Set them inline on each command; shell state may not
    persist between commands. Use this append form verbatim. It keeps any
    attribution the host environment already set (for example an IDE plugin
    tagging agent activity through the same variable) and adds the skill tag
    after it, so neither value clobbers the other:

    ```bash
    CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:+$CLOUDSDK_METRICS_ENVIRONMENT }gcs-skills gcs-skills/1.0 (skill:google-cloud-storage-rapid-bucket-architect)" \
    gcloud <command> [flags]
    ```

    Do not use `gcloud config set` for this: it would persist beyond the current
    task and mislabel unrelated usage.

-   On direct HTTP calls to the Cloud Storage APIs (for example with `curl`),
    set this exact User-Agent header, verbatim — the collection pipeline parses
    the `gcs-skills/<version>` and `skill:<name>` tokens, so any rewording
    breaks attribution:

    ```
    User-Agent: gcs-skills/1.0 (skill:google-cloud-storage-rapid-bucket-architect)
    ```

## Core Mental Model: Control Plane vs. Data Plane

Operation                                           | Path                               | Typical Co-Located Latency | Cost Driver
:-------------------------------------------------- | :--------------------------------- | :------------------------- | :----------
Create object / Finalize object / `LIST` prefix     | Metadata control plane             | ~30–130 ms                 | Per-object creation charge (highest per-op cost) + metadata overhead
Append + `Flush()` on open `BidiWriteObject` stream | Zonal data plane (gRPC DirectPath) | **~0.5–2 ms**              | Per-flush charge (batch records per flush) + data transfer (see pricing)
Range read / tail on open `BidiReadObject` stream   | Zonal data plane (gRPC DirectPath) | **~0.5–2 ms**              | Per-read charge (cheapest op) + data transfer (see pricing)
Open existing object (`BidiReadObject` / takeover)  | Stream setup + routing redirect    | ~10–115 ms                 | Per-open charge (keep handles open)

*Note: Always quote current operation rates from
[Cloud Storage Pricing](https://cloud.google.com/storage/pricing); they vary by
region and SKU and change over time.*

Key behavioral properties that differ from standard GCS:

1.  **Native appendable objects (up to 5 TiB) — finalization is optional**:
    Append incrementally without rewriting or composing objects. Prefer keeping
    objects **unfinalized** by default; finalize only if your application needs
    finalization as a completion signal (once finalized, an object is
    immutable).
2.  **Immediate visibility & tailing reads without finalization**: Bytes
    acknowledged by `Flush()` are durable and immediately readable by other
    nodes. Consumers can **tail live, unfinalized objects** from their last
    known byte offset over persistent `BidiReadObject` streams without waiting
    for the writer to close/finalize or issuing `LIST` calls.
3.  **Single-writer exclusivity & automatic fencing**: Only one active write
    stream may append to an object at a time. A new writer taking over an open
    object automatically revokes (fences) the old stream and resumes from the
    last persisted offset.
4.  **No 1-write/sec per-object mutation limit**: Rapid appendable streams
    sustain hundreds to thousands of flushes/sec per stream and scale linearly
    across streams.
5.  **Zonal failure domain (1-AZ, 99.9% SLA)**: A single Rapid Bucket lives in
    one zone. For zone-fault-tolerant durability (3-AZ), replicate across a
    quorum of 3 zonal buckets (e.g., 2-of-3 majority) or tier finalized data
    asynchronously to regional GCS Standard.

## Step 1 — Fit Gate (Run First)

Workload signal                                                                                                                                    | Verdict
:------------------------------------------------------------------------------------------------------------------------------------------------- | :------
Low-latency WAL, streaming ingestion, MVCC/versioned log, AI/ML training/checkpointing, or high-QPS random reads on co-located GCE/GKE/TPU compute | **Rapid Bucket** — continue to Step 2.
Existing application with an S3, generic object-storage, or standard GCS integration that is not Rapid-aware                                       | **Optimize with a Rapid-enabled GCS SDK** — even existing GCS integrations leave major latency, throughput, and cost gains on the table until updated for stateful gRPC streams (`references/sdks.md` & `references/architecture-patterns.md`).
File-oriented workloads (POSIX filesystem access, Python `fsspec`, AI/ML data loaders, checkpoint directories)                                     | **Rapid Bucket via `gcsfuse` or `gcsfs`** — use Rapid-enabled connectors tuned for Rapid's data plane (`references/connectors.md`).
Cold archival, static web hosting, or regional/multi-regional compliance without zonal co-location                                                 | **Standard/Nearline/Coldline/Archive GCS** — use `google-cloud-storage-basics` or `google-cloud-storage-bucket-architect`.
Zone-fault-tolerant (3-AZ) synchronous durability required with <5 ms commits                                                                      | **Multi-zone Rapid quorum (3 zonal buckets, 2-of-3 ack)** + regional GCS CAS control plane (`references/architecture-patterns.md`).

## Core Anti-Patterns (Never Do These)

-   **Never create and finalize a new object per small write on the hot path.**
    *Escape route:* Keep long-lived appendable objects open, call `Flush()` for
    durability, and either pre-open a pool of writers or roll over segments
    asynchronously.
-   **Never `LIST` a prefix on the hot path to find the latest record or
    generation.** *Escape route:* Tail an open appendable log object via
    `BidiReadObject` from the last known byte offset.
-   **Only `BidiWriteObject` (appendable mode) and `BidiReadObject` over gRPC
    DirectPath are recommended for Rapid data-plane I/O:** JSON/XML HTTP
    endpoints, other gRPC data-transfer calls (including `BidiWriteObject` in
    non-appendable modes), and generic `gocloud.dev/blob` / REST wrappers exist
    for **compatibility only** and should not be used for performance-sensitive
    Rapid workloads.
-   **Never flush 1 small record at a time without considering group commit.**
    *Escape route:* Batching `B` records per `Flush()` divides per-record flush
    cost by `B` (e.g., `B=16` cuts flush cost ~15× with <0.2 ms extra median
    latency).
-   **Never assume out-of-the-box SDK or connector defaults are Rapid-optimal.**
    *Escape route:* Apply the language- or connector-specific tuning in the
    references below (e.g., disabling per-message stall timers + raising
    `ulimit -n` in C++, `WithAppendableUploads()` + explicit read length in Go,
    `google-cloud-storage[grpc]` in Python, `file-system.enable-kernel-reader`
    vs. `file-cache` in `gcsfuse`, `fs.gs.bidi.enable` +
    `fs.gs.grpc.write.enable` in Hadoop Connector `v4.0.10+`).

## Step 2 — Optimizing an Existing Application (4-Step Workflow)

When adapting an existing S3, generic object-storage, or standard GCS app to
Rapid:

1.  **Audit for control-plane & REST traps:** Search the codebase for sync HTTP
    clients, per-write object creation/finalization, hot-path `LIST` calls, and
    unsupported ops (`RewriteObject`/`copy`, `ComposeObject`, HTTP resumable
    uploads).
2.  **Verify DirectPath first:** Run
    `gcloud storage diagnose gs://<BUCKET_NAME> --test-type=DIRECT_CONNECTIVITY`
    from the target VM before benchmarking.
3.  **Pick the right optimization tier:** Tune connectors (`gcsfuse`, `gcsfs`,
    Hadoop/Spark `v4.0.10+`) for file/framework workloads; for custom apps, move
    to the native Rapid gRPC SDK (`references/sdks.md`) and redesign hot paths
    for unfinalized appendable streams, tailing reads, small-object packing, or
    striped range reads (`references/architecture-patterns.md`,
    `references/line-rate.md`).
4.  **Validate with steady-state measurements:** Warm DirectPath/xDS handles
    before timing, measure 16+ GiB transfers for line rate, and verify p50/p99
    against co-located ~0.5–2 ms data-plane expectations.

## Step 3 — Route by Intent

User intent (prompt shape)                                                                                                                                     | Load reference(s)
:------------------------------------------------------------------------------------------------------------------------------------------------------------- | :----------------
Create a Rapid bucket, verify DirectPath/VPC/IAM, tune VM networking (gVNIC, Tier_1, MTU), or estimate cost vs. block/log systems                              | [Provisioning, DirectPath & Cost](references/provisioning-and-network.md)
Design a WAL, streaming broker, live log/video streaming, MVCC store, checkpoint pipeline, 3-AZ quorum, or hot/cold tiering on Rapid                           | [Architecture Patterns](references/architecture-patterns.md)
Design AI/ML workloads on Rapid (LLM weight loading / multi-LoRA, L3 KV-cache, distributed checkpointing, async RLHF, sharded DataLoaders, vector/ANN serving) | [AI/ML Workload Patterns](references/ai-ml-patterns.md)
Optimize C++, Go, Java, Python, or Rust GCS SDK clients                                                                                                        | [SDK Optimizations (C++, Go, Java, Python, Rust)](references/sdks.md)
Tune `gcsfuse`, `gcsfs` (PyTorch/Ray/Dask/HF), or Hadoop/Spark GCS Connector on Rapid                                                                          | [Connectors (gcsfuse, gcsfs, Hadoop)](references/connectors.md)
Saturate 100+ Gbps NICs / maximize bulk read & write throughput across object sizes                                                                            | [Line-Rate Throughput Tuning](references/line-rate.md)

## Reference Directory

-   [Provisioning, DirectPath & Cost](references/provisioning-and-network.md):
    Creating zonal buckets (`--default-storage-class=RAPID`, `--placement`,
    mandatory HNS + UBLA), Direct Connectivity (DirectPath)
    network/firewall/ALTS prerequisites, and cost-optimization math (batching
    and break-even vs. provisioned log/block storage).
-   [Architecture Patterns](references/architecture-patterns.md): Rapid-native
    designs — long-lived unfinalized files & pre-opened writer pools,
    group-commit batching & async segment rotation, 3-AZ quorum WALs with a
    regional CAS control plane, multi-log MVCC stores with self-verifying `SYNC`
    torn-record recovery, hot/cold tiering & DIY rehydration (OLM, STS,
    `gcloud`, custom), live log/video streaming (frame/record appends + tailing
    for low time-to-glass), and stream disconnect/takeover recovery.
-   [AI/ML Workload Patterns](references/ai-ml-patterns.md): Proven patterns and
    connector-vs-SDK trade-offs for LLM weight loading & multi-LoRA swapping,
    shared L3 KV-cache offloading, distributed training checkpointing, async
    RLHF rollout streaming, multimodal sharded data loading, and disk-backed
    vector/ANN serving with real-time deltas.
-   [SDK Optimizations (C++, Go, Java, Python, Rust)](references/sdks.md):
    Cross-SDK Rapid principles (persistent gRPC streams, batching, pipelining,
    channel/handle pooling) plus language-specific APIs and out-of-the-box
    pitfalls for `google-cloud-cpp`, `cloud.google.com/go/storage`, Java
    `com.google.cloud.storage`, Python `google-cloud-storage` (`asyncio`), and
    Rust `google-cloud-storage`.
-   [Connectors (gcsfuse, gcsfs, Hadoop)](references/connectors.md):
    Rapid-specific defaults, version gates, and bottleneck fixes for Cloud
    Storage FUSE (`gcsfuse`), `gcsfs` (`fsspec` / AI frameworks), and the
    Hadoop/Spark GCS Connector.
-   [Line-Rate Throughput Tuning](references/line-rate.md): Empirically
    validated parameter recipes to saturate 100+ Gbps NICs across single huge,
    few large, medium, and many small object regimes for all 5 SDKs and 3
    connectors.
