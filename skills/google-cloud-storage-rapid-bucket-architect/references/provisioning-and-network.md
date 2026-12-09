# Provisioning, Direct Connectivity (DirectPath), and Cost Modeling

*Current as of Cloud Storage Rapid Bucket / `gcloud` CLI (2026).*

## Decision Table: Bucket Setup & Networking

Requirement                                              | Configuration
:------------------------------------------------------- | :------------
Create a Rapid Bucket                                    | `--default-storage-class=RAPID` + `--placement=<ZONE>` + `--location=<REGION>` + `--enable-hierarchical-namespace` + `--uniform-bucket-level-access`
Achieve lowest latency                                   | Co-locate GCE/GKE/TPU compute in the **same zone** as `--placement` over **Direct Connectivity (DirectPath)**
Access from another zone in the same region (DirectPath) | Works with a very small performance impact (usually <1 ms added latency)
Access over CloudPath (GFE fallback)                     | Works, but **avoid for maximum performance**; use multi-channel gRPC if CloudPath is unavoidable
Saturate 100–200 Gbps per VM                             | **gVNIC** + **Tier_1** networking + **VPC MTU `8896`** + largest machine shape (see VM Network Configuration below)
Enforce zone-fault-tolerant durability (3-AZ)            | Provision 3 zonal buckets in 3 zones of the same region and replicate across a 2-of-3 quorum (see `references/architecture-patterns.md`), or tier finalized objects to regional GCS Standard

## 1. Creating a Rapid Bucket

Zonal buckets (Rapid Bucket) **require** both Hierarchical Namespace (HNS) and
Uniform Bucket-Level Access (UBLA), plus a single-zone `--placement` within
`--location`.

```bash
CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:+$CLOUDSDK_METRICS_ENVIRONMENT }gcs-skills gcs-skills/1.0 (skill:google-cloud-storage-rapid-bucket-architect)" \
gcloud storage buckets create gs://<BUCKET_NAME> \
  --location=<REGION> \
  --placement=<ZONE> \
  --default-storage-class=RAPID \
  --enable-hierarchical-namespace \
  --uniform-bucket-level-access
```

Example: `--location=us-east4 --placement=us-east4-b`.

### Key Hard Limits & Constraints

-   **Max appendable object size:** **5 TiB**. Rotate to a new object before
    hitting this limit.
-   **Concurrent writers per object:** **1 active writer stream**. Opening a
    second write stream on the same unfinalized object automatically fences
    (revokes) the first stream.
-   **Availability SLA:** **99.9% monthly** (single-zone failure domain).
-   **API requirement & unsupported legacy ops:** Standard REST/JSON resumable
    uploads (`uploadType=resumable`, triggered automatically by sync HTTP SDKs
    for `>8 MiB` writes in Python / `>20 MiB` in C++) fail with
    `400 Bad Request`, and `RewriteObject` / `copy()` and `ComposeObject`
    (`gcloud storage objects compose`) are unsupported on zonal buckets. Use
    gRPC `BidiWriteObject` / `BidiReadObject` via Rapid-enabled SDKs or
    connectors, and HNS atomic `MoveObject` (`moveBlob`) for renames.

## 2. Direct Connectivity (DirectPath) Prerequisites

Without DirectPath, gRPC traffic falls back to CloudPath through Google Front
Ends (GFEs). **Avoid CloudPath for maximum performance.**

**Never benchmark or deploy a latency-sensitive Rapid workload without verifying
all four DirectPath prerequisites:**

1.  **Compute origin & placement:** Traffic must originate from a Compute Engine
    VM (including GKE nodes / TPU VMs) or Cloud Run Direct VPC Egress in the
    **same region**. Co-locating in the **same zone** as `--placement` delivers
    the lowest latency; accessing from another zone in the same region has a
    very small performance impact (usually <1 ms).
2.  **Attached service account (required for ALTS):** Every VM **must** have a
    service account attached - even if that SA has no GCS IAM roles and the app
    authenticates with different credentials. **Why:** DirectPath requires an
    attached VM service account to complete the Application Layer Transport
    Security (ALTS) handshake.
3.  **VPC firewall & routes (egress allowed on all ports):**
    -   IPv4 CIDR: `34.126.0.0/18` (all destination ports)
    -   IPv6 CIDR: `2001:4860:8040::/42` (all destination ports)
    -   Control endpoints: `storage.googleapis.com:443` and
        `directpath-pa.googleapis.com:443`
4.  **DirectPath routing, MTU, & gRPC version:** Ensure the VPC subnet and VM
    support DirectPath routing (IPv4-only VMs work over `34.126.0.0/18` - global
    IPv6 is not strictly required when IPv4 DirectPath egress is open) and use a
    modern gRPC runtime (`>= 1.65.1`; `1.85+` recommended). Direct Connectivity
    performs best with a **VPC MTU of `8896`**. Warm up clients on startup by
    opening a short `BidiReadObject` or appendable `BidiWriteObject` stream (the
    first xDS/DirectPath bootstrap can take ~2 s); metadata calls like
    `GetBucket` hit a different frontend and do not warm the data path.

### VM Network Configuration for 100–200 Gbps

Default VM networking caps well below Rapid's per-host throughput. For bulk or
line-rate workloads, configure all of the following (validated at ~20 GB/s on a
200 Gbps VM):

Setting                 | How                                                                                                                                             | Why
:---------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------- | :--
**gVNIC**               | `--network-interface=nic-type=GVNIC,...` (image must support gVNIC)                                                                             | Required for Tier_1 and the highest per-VM bandwidths (VirtIO-Net caps lower)
**Tier_1 networking**   | `--network-performance-configs=total-egress-bandwidth-tier=TIER_1`                                                                              | Raises the per-VM **egress** cap (e.g., 200 Gbps on the largest shapes). Uploads to Rapid are VM egress, so this mainly lifts write throughput; reads are ingress and aren't limited by the egress tier
**VPC MTU `8896`**      | `gcloud compute networks create <NET> --subnet-mode=custom --mtu=8896` (or stop attached VMs, run `networks update --mtu=8896`, then start VMs) | ~6× fewer packets per GiB than 1460; lowers per-packet CPU and lifts throughput
**Large machine shape** | Pick the largest shape in the family (e.g., 192 vCPU for 200 Gbps)                                                                              | Per-VM bandwidth scales with vCPU count; smaller shapes have lower caps
**Same zone as bucket** | VM zone = bucket `--placement`                                                                                                                  | Lowest latency; cross-zone in-region adds <1 ms
**File descriptors**    | `ulimit -n 131072` (or `LimitNOFILE` in systemd)                                                                                                | Sharded DirectPath clients open thousands of sockets

Verify on the VM before benchmarking:

```bash
basename "$(readlink -f /sys/class/net/<NIC>/device/driver)"  # expect: gve
ip link show <NIC> | grep mtu                                 # expect: mtu 8896
# Run from workstation/Cloud Shell with compute.instances.get permission:
CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:+$CLOUDSDK_METRICS_ENVIRONMENT }gcs-skills gcs-skills/1.0 (skill:google-cloud-storage-rapid-bucket-architect)" \
gcloud compute instances describe <VM> --zone=<ZONE> \
  --format='value(networkPerformanceConfig.totalEgressBandwidthTier)'  # TIER_1
```

Local SSD is **not** required for direct-to-RAM SDK workloads; add it only for
`gcsfuse` `file-cache` on hot multi-epoch working sets.

### Verifying DirectPath with `gcloud storage diagnose`

Run Google Cloud's built-in Direct Connectivity diagnostic from your target VM
before benchmarking (verifies DirectPath connectivity via `buckets describe` and
runs follow-up diagnostics automatically if it fails):

```bash
CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:+$CLOUDSDK_METRICS_ENVIRONMENT }gcs-skills gcs-skills/1.0 (skill:google-cloud-storage-rapid-bucket-architect)" \
gcloud storage diagnose gs://<BUCKET_NAME> \
  --test-type=DIRECT_CONNECTIVITY
```

> [!TIP]
>
> **DirectPath sanity check:** A co-located GCE VM with active DirectPath sees
> **~0.5-1.5 ms p50** for small `Flush()` and open-stream range reads. If
> latency is significantly higher than expected from a same-region VM, run
> `gcloud storage diagnose gs://<BUCKET_NAME> --test-type=DIRECT_CONNECTIVITY`
> and check attached SA, VPC egress firewall rules, and route tables.

### Unfinalized Objects & Operational Lifecycle

-   **Default to unfinalized:** Unfinalized appendable objects are immediately
    visible in the bucket namespace, support concurrent tailing reads, and can
    be deleted normally (`DeleteObject` / `gcloud storage rm`).
-   **Unsupported legacy features:** Zonal buckets do not support Object
    Lifecycle Management `SetStorageClass`, object versioning, MD5 hashes,
    `ComposeObject`, `RewriteObject` (`copy`), or HTTP resumable uploads.
-   **Cross-bucket tiering & cleanup:** Transferring unfinalized objects out of
    a Rapid Bucket (e.g., via Storage Transfer Service) snapshots current bytes
    and marks the destination copy finalized. Always clean up abandoned or
    unused pre-opened unfinalized objects via application shutdown/TTL cleanup
    or bucket `Delete` lifecycle rules.

## 3. Cost Model & Economic Levers

Rapid Bucket is **strictly pay-per-use ($0/hr when idle)**, unlike provisioned
block storage or self-managed log clusters (e.g., BookKeeper / Kafka) that
charge 24/7 for peak provisioned capacity.

### Cost Components

*Rates vary by region and SKU and change over time; always quote current rates
from [Cloud Storage Pricing](https://cloud.google.com/storage/pricing).*

Billed Component         | Relative Magnitude                             | Optimization Lever
:----------------------- | :--------------------------------------------- | :-----------------
Object creation          | Highest per-op charge (~2× a flush)            | Reuse long-lived appendable objects instead of creating 1 object/record
Durable `Flush()`        | Main per-record cost driver for WALs           | **Group-commit batching**: packing `B` records per `Flush()` divides flush cost by `B`
Object open              | ~1/3 of a flush                                | Keep `BidiReadObject` / `ObjectDescriptor` handles open; disable unused multi-stream prefetch
Range read               | Cheapest op (~1/30 of a flush)                 | Pipeline multiple ranges on one open stream; use `InitialReadRanges` (C++) for cold reads
Data transfer (in / out) | Per-GiB data transfer/processing (see pricing) | Compress payloads if CPU headroom allows
Storage                  | Per GiB-month (billed per GiB-second)          | Tier cold finalized segments to regional GCS Standard; delete compacted WALs promptly

### Group-Commit Batching Pareto Trade-off (Illustrative, 1 KiB Records)

Batch Size (`B`)    | Flush Cost vs. `B=1` | Co-Located p50 Latency
:------------------ | :------------------- | :---------------------
`B = 1` (unbatched) | 1× (baseline)        | ~0.60 ms
`B = 4`             | ~4× cheaper          | ~0.63 ms
`B = 16`            | ~15× cheaper         | ~0.70 ms
`B = 64`            | ~50× cheaper         | ~1.27 ms
`B = 256`           | ~110× cheaper        | ~2.36 ms

**Key takeaway:** Moving from `B=1` to `B=16` cuts write cost by **~15×** while
adding only **~0.1 ms** to median commit latency. Even at `B=64`, median latency
stays near ~1.3 ms while write cost drops nearly **50×**. To compare against a
fixed-cost provisioned cluster or block volume, compute the per-record write
cost from current per-flush rates divided by `B`, then divide the cluster's
hourly cost by `(cost_per_record * 3600)` to estimate the sustained appends/sec
break-even point.

## Documentation

-   [Cloud Storage Rapid Bucket overview](https://cloud.google.com/storage/docs/rapid/rapid-bucket)
-   [Read and append to objects in zonal buckets](https://cloud.google.com/storage/docs/rapid/use-objects-in-zonal-buckets)
-   [gRPC Direct Connectivity prerequisites](https://cloud.google.com/storage/docs/direct-connectivity)
-   [Cloud Storage Pricing](https://cloud.google.com/storage/pricing)
