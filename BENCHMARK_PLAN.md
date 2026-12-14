# Performance Benchmarks — Design and Implementation Plan

This plan adds a repeatable S3 performance benchmark for Candybox. Each run provisions a short-lived
cluster on DigitalOcean, deploys one Candybox build to it, drives the S3 gateways with
[warp](https://github.com/minio/warp), stores the results and destroys the machines. A run starts
when a release is cut, or by hand from the Actions tab. Nothing runs on a schedule.

Comparisons with other object stores (Ceph RGW, Garage, SeaweedFS, MinIO and others) are out of
scope for now. The harness keeps the system under test behind one deploy step, so a later change
can add them without changing the workload or the result format.

## 1. Goals and non-goals

Goals:

- Measure the throughput and latency of the S3 path (gateway, node, BookKeeper, ZooKeeper) on a
  multi-host cluster whose hardware is recorded with the results.
- Benchmark any git ref: a release tag, a branch or a commit.
- Run automatically for each release, and on demand (`workflow_dispatch`).
- Compare a run with an earlier baseline (by default the latest release that has results) and show
  the differences in the job summary.
- Keep cost low and bounded: per-second billed droplets that live only for the run, a teardown that
  runs even when the job fails or is cancelled, and a sweeper for anything left behind.
- Let developers run the same scripts on one machine with Docker, to check the harness or get a
  rough number.

Non-goals (for this change):

- Benchmarks of other products (the deploy layer is ready for them; see §12).
- Nightly or per-PR performance runs, and failing a build on a regression. The comparison is
  informational until enough runs exist to know the noise level.
- Publishing performance claims in the README or docs site. Numbers are evidence attached to a
  release; claims need their own review (constitution §VII and the documentation rules).
- Microbenchmarks of the LSM engine (`PutLockHoldBenchmark` stays as it is).
- Tuning Candybox for the release benchmark. Release runs use the shipped defaults, with only heap
  sizes and addresses changed, so the numbers describe what a user gets. Tuned settings run
  separately, as named tuning sets (§9), and are never published as a release's result.

## 2. Constitution check

The harness is test tooling. It does not change any product guarantee (§I–§VII), wire or storage
format, configuration key, default, or limit. It deploys the documented multi-host topology (not
`candybox-standalone`, which §I excludes from deployment guarantees) with the default 3-way
replication and quorums, and it runs the gateway with SigV4 authentication on, so the measured path
includes signature checks and ACL evaluation. Durable state exists only on the throwaway droplets.

## 3. Where it runs

DigitalOcean, chosen for cost: per-second billing, dedicated-vCPU sizes, local NVMe disks and a
private VPC network. The defaults are below; every size and the region are workflow inputs, and the
workflow checks that each size exists in the region before creating anything.

| Role | Count | Default size | Runs |
|---|---|---|---|
| `meta` | 1 | `s-2vcpu-4gb` (Basic) | ZooKeeper, BookKeeper metadata init |
| `storage` | 3 | `so-4vcpu-32gb` (Storage-Optimized, local NVMe) | one bookie, one Candybox node and one S3 gateway each |
| `client` | 1 | `c-8` (CPU-Optimized, 8 dedicated vCPU) | warp, iperf3 client |

Default region: `nyc1`. Storage-Optimized and CPU-Optimized droplets are offered only in some regions (`nyc1`, `lon1`, `sfo2`, `sgp1`, `blr1` at the time of writing), not in `nyc3`.

Notes on the choices:

- **Co-located storage hosts.** Each storage host runs a bookie, a node and a gateway. This is the
  smallest topology that exercises 3-way replication across machines, and it is how a small
  deployment would likely be laid out. It means the three processes share 4 vCPUs, which the
  results must state. Splitting them later is a topology change, not a harness change.
- **Local disk only.** BookKeeper journal and ledger directories sit on the droplet's local NVMe.
  DigitalOcean Block Storage volumes have IOPS and throughput caps that would dominate fsync-bound
  writes, so the harness never attaches one.
- **Gateways on every storage host.** warp spreads requests over the three gateways
  (`--host-select roundrobin`), the way a load balancer would.
- **Containers with host networking.** All services run from images with `--network host`, so there
  is no Docker NAT on the data path. Bookies and nodes advertise the droplet's private VPC address.
- **Docker, not the release tarball.** Each service runs from an image: the Candybox node image
  (for a release, the image the release published; otherwise built from the ref) and
  the official `apache/bookkeeper` and `zookeeper` images. Host networking and bind-mounted data
  directories keep Docker off the data path: packets skip the bridge and NAT, and journal and ledger
  writes go straight to the local disk, not through the overlay filesystem. No CPU or memory limits
  are set, so the JVMs see the whole host. What remains is Docker's default seccomp filter, a small
  cost per system call that is negligible next to network round trips and fsyncs. In exchange the run needs no JDK or
  BookKeeper installation on the droplets, and the node image is the artifact users deploy
  (`docker-compose.yml`, the Helm chart). Running the `bin/` scripts from the release tarball would
  also need a JDK and a BookKeeper and ZooKeeper install per droplet, and would measure the same
  JVM code.
- **JVM sizes follow the host.** 7/16 of a storage host's memory goes to the three JVMs (bookie
  heap 1/16 and direct memory 1/8, node heap 1/8, gateway heap 1/8); the rest is page cache. The
  Candybox and BookKeeper settings are otherwise the shipped defaults.

Approximate cost (list prices at the time of writing; check before relying on them): about
$1.50 per cluster-hour with the default sizes. A `standard` run takes about 90 minutes including
image build, provisioning and teardown, so roughly $2–3 per release. A `quick` run is well under $1.

Two sizing constraints came out of testing the harness:

- **Disk.** warp deletes its objects after each test, but Candybox frees the space only after its GC
  grace period, and BookKeeper only when it compacts its entry logs, so the bytes written by a whole
  profile accumulate. A bookie turns read-only at 95% disk use, and every later write fails. The
  preflight therefore refuses storage sizes with less than 300 GB of disk for `standard` (50 GB for
  `quick`).
- **Gateway memory.** The gateway holds request bodies in direct memory, which defaults to its heap
  size. With 512 MiB, 32 concurrent 64 MiB uploads exhausted it and requests failed with HTTP 500.
  The JVM sizes below leave the gateway an eighth of the host's memory.

## 4. Workloads

Profiles live in `benchmarks/profiles/*.conf`. Each line is one warp test: a name, the warp
subcommand and its arguments. Each test uses its own bucket, so one test's leftovers do not affect
the next. Before the first test, a discarded 30-second mixed warm-up loads the JVMs and spreads the
partitions over the nodes.

`standard` (release runs; 39 minutes of measurement, about 65 minutes with warp's per-test
upload and cleanup):

| Test | warp command | What it shows |
|---|---|---|
| `put-4k` | `put --obj.size 4KiB` | Small-object write path: WAL append and locator, little data |
| `put-1m` | `put --obj.size 1MiB` | One Syrup chunk per object |
| `put-1m-c4` | `put --obj.size 1MiB --concurrent 4` | Latency at light load |
| `put-64m` | `put --obj.size 64MiB` | Streamed upload across frames, dedicated Syrup lanes |
| `get-4k` | `get --obj.size 4KiB` | Small-object read path, index lookups |
| `get-1m` | `get --obj.size 1MiB` | |
| `get-64m` | `get --obj.size 64MiB` | Large reads |
| `get-range-64m` | `get --obj.size 64MiB --range-size 1MiB` | Range GET |
| `stat-4k` | `stat --obj.size 4KiB` | HEAD |
| `delete-4k` | `delete --obj.size 4KiB` | Tombstones (multi-object delete) |
| `list-4k` | `list --obj.size 4KiB` | Partition scatter-gather listing |
| `mixed-1m` | `mixed --obj.size 1MiB` | 45% GET, 30% HEAD, 15% PUT, 10% DELETE |
| `multipart-160m` | `multipart-put --parts 20 --part.size 8MiB` | Multipart upload |
| `ops-copy` | `ops copy --sizes 1KiB,1MiB,64MiB,1GiB --repeat 20` | Zero-copy copy: latency should not grow with size |
| `ops-rename` | `ops rename --sizes 1KiB,64MiB,1GiB --repeat 20` | Zero-copy rename, same and other partition |
| `ops-delete-prefix` | `ops delete-prefix --counts 1000,10000,100000` | Prefix delete: time should not grow with the key count |

The `ops-*` tests run after the warp tests, so adding them did not change the conditions of the
warp tests. They are described in §4a.

`quick` (ad hoc checks; about 5 minutes of load): `put-1m`, `get-1m` and `mixed-1m` at 30 seconds
each, then `ops-copy` (1 KiB and 64 MiB) and `ops-delete-prefix` (1,000 and 10,000 keys).

Common settings: path-style requests, region `us-east-1`, 32 concurrent operations unless the test
says otherwise, fixed durations (not `--autoterm`, so runs have the same length and can be compared).

The harness also records, per run:

- each host's CPU model, core count, memory, kernel and disk layout;
- a 30-second `fio` test of 4 KiB writes with an fsync after each one on the storage disk, which
  approximates the BookKeeper journal;
- `iperf3` throughput from the client to each storage host over the private network.

These explain differences between runs that come from the hardware rather than the code.

## 4a. Operations whose cost should not grow with the data

Candybox's distinctive operations are copy and rename that move no bytes, and deleting a whole
prefix or key range with one tombstone per partition. warp cannot measure them: it has no CopyObject
test, and S3 has no rename or delete-by-prefix call at all (deleting a prefix over S3 means listing
it and deleting key by key). So `ops/OpsBench.java` calls them through Candybox's native client,
which every release ships (`copyCandy`, `renameCandy`, `deleteRangeByPrefix`).

The evidence is the shape of the curve: each test times the operation at several sizes, and next
to it the operation that does grow with the data, on the same cluster in the same run.

- **copy**: per size, upload one object (time grows with size), then copy it 20 times (after 3
  discarded warm-up copies). Expected: copy latency flat from 1 KiB to 1 GiB.
- **rename**: per size, upload one object, then rename it along a chain 20 times to keys in the
  same partition and 20 times to keys in other partitions (a cross-partition rename is a zero-copy
  put plus a durable intent and a conditional delete, so it costs more, but should not grow with size).
- **delete-prefix**: first delete 2,000 keys one by one with 32 threads to measure the key-by-key
  rate. Then per count, write that many 1-byte objects under a fresh prefix, delete the prefix with
  one call, and confirm a listing of it is empty. Expected: delete time flat from 1,000 to 100,000
  keys; the one-by-one estimate (count ÷ measured rate) grows linearly.

Details that keep the numbers honest:

- **Wait for partitions to stop moving.** A new bucket starts with every partition on one node, and
  the balancer may move some of them over the following rounds. A moving partition does not answer,
  so a test run during that measured handovers: one local run timed a 1,000-key prefix delete at
  2.8 s against 35 ms otherwise. OpsBench waits until every partition has an owner and no owner has
  changed for 10 s (two balancer rounds), records the wait and how many of the bucket's partitions
  each node owns, and checks again after the test: only a partition that changed owner during the
  test makes the summary warn. It does not wait for an even spread: the balancer evens out
  partitions per node across all buckets, not within one, so a new bucket can stay mostly on one
  node. (The first version did wait for an even spread, and in the second 0.1.2 release run it
  waited 180 s for a placement that never came and flagged valid timings.)
- **Large objects use multipart upload** (8 MiB parts), which every release supports; streamed
  uploads need 0.2+ nodes.
- **Each test bucket has 8 partitions** (the shipped default), whatever the tuning set says.
- **Visible deletion is not reclaimed space.** The prefix is gone from reads and listings when the
  call returns; the bytes are reclaimed later by compaction and garbage collection.
- **Runtime.** OpsBench is a single Java source file run with `java OpsBench.java` in a JDK
  container (`JDK_IMAGE` in `versions.env`) against the client jars of the image under test, so it
  needs no build step and always uses the benchmarked release's own client.

First local evidence (one machine, 0.1.2, before the settle wait was added for copy): copy p50
15.8–19.4 ms for 1 KiB to 64 MiB while the upload grew from 44 ms to 1.5 s; rename p50 about 5 ms
(same partition) and 34–74 ms (other partition) from 1 KiB to 1 GiB while the upload grew to 24 s;
prefix delete 27–35 ms for 1,000 to 100,000 keys against an extrapolated 1.1–110 s one by one.

## 5. Benchmark tool

warp v1.8.2, pinned in `benchmarks/versions.env`. MinIO has archived its open-source server and
stopped publishing binaries and images, and the state of the warp repository is uncertain, so the
workflow builds warp with `go install github.com/minio/warp@v1.8.2`. The Go module proxy keeps
published versions and the checksum database verifies them, so the build does not depend on
GitHub releases or Docker Hub. warp is AGPL-3.0; it is used as a separate tool and is not
distributed with Candybox.

## 6. Results

Each run writes one directory, archived as `candybox-benchmark-<label>.tar.gz`:

```
meta.json            ref, commit, profile, region, sizes, image and tool versions, timings
summary.json         one entry per test: ops/s, MiB/s, latency (avg, p50, p90, p99), errors
summary.md           the same as a table, plus the baseline comparison when there is one
env/<host>/          sysinfo.txt, fio.json, iperf3.json (client only)
warp/<test>.json.zst warp's own benchmark data (re-analyzable with `warp analyze` / `warp cmp`)
warp/<test>.txt      warp's printed analysis
logs/<host>/         service logs, collected before teardown
```

Where results go:

- Every run: a workflow artifact (90-day retention) and the job summary.
- Release runs: the archive is also uploaded to the GitHub Release as an asset, which is the
  durable record and the baseline source for later runs.

The comparison takes the baseline's `summary.json` and shows the percentage change of throughput
and p50/p99 latency per test. It notes when the baseline ran on different CPU models or sizes,
because then the comparison mostly measures hardware.

## 7. Automation

`.github/workflows/benchmark.yml`, triggered by `workflow_dispatch` only. Inputs:

| Input | Default | Meaning |
|---|---|---|
| `ref` | (the selected branch) | Git ref to benchmark: tag, branch or commit |
| `profile` | `quick` | `quick` or `standard` |
| `baseline` | (latest release with results) | Release tag whose results to compare with; `none` to skip |
| `publish` | `false` | Upload the archive to the GitHub Release named by `ref` (must be a release tag) |
| `region` | `nyc1` | DigitalOcean region |
| `storage-size`, `client-size`, `meta-size` | see §3 | Droplet sizes |

The release workflow dispatches it after pushing the tag, the same way it dispatches the Docker
image: `gh workflow run benchmark.yml --ref main -f ref=vX.Y.Z -f profile=standard -f publish=true`.
Running main's copy of the workflow means older tags can be benchmarked (backfilled) with the
current harness.

Steps of one run (one job, so the private SSH key never leaves the runner):

1. Skip with a notice when the `DIGITALOCEAN_ACCESS_TOKEN` secret is not set, so forks and
   unconfigured repositories do not fail.
2. Check out the harness (workflow ref) and the target (`ref`), and build warp. Choose the Candybox
   node image: the `image` input if given; for a release tag, the image that release published
   (`zetaplusae/candybox:X.Y.Z`, waiting up to 30 minutes for the Release workflow to publish it),
   which the storage hosts pull themselves; otherwise build it from the target's `Dockerfile`. The
   first runs showed that the in-Docker Maven build can fail when Maven Central rate-limits the
   runner, and it takes about 25 minutes, so release runs avoid it.
3. Generate a one-off SSH key and import it; create a cloud firewall that allows SSH only from the
   runner's public address and any traffic between the run's droplets; create the five droplets
   with a run-specific tag. cloud-init installs Docker, fio and iperf3 and stops unattended upgrades,
   so package updates do not run during measurements.
4. Copy the Candybox image to the storage hosts (`docker save | ssh docker load`) and warp to the
   client.
5. Start ZooKeeper, initialize BookKeeper metadata, start the bookies, then the nodes, then the
   gateways, waiting for each layer (`listbookies`, `/readyz`) before the next.
6. Record host information, fio and iperf3; run the warm-up and the profile; collect logs.
7. Summarize, compare with the baseline, upload the artifact and (if `publish`) the release asset.

A separate teardown job runs with `if: always()` after the run job, so it also runs after a failure
or cancellation. It deletes the run's droplets by tag, the firewall and the SSH key.

`.github/workflows/benchmark-sweeper.yml` is a safety net: every six hours it deletes benchmark
droplets, firewalls and keys older than four hours, in case teardown itself failed. It never starts
a benchmark.

Concurrency: one benchmark at a time per repository (`concurrency: benchmark`, not cancelled), so
two runs never share an account quota or confuse a baseline.

### Secrets and permissions

- `DIGITALOCEAN_ACCESS_TOKEN` is a repository secret. A custom-scoped token with create, read and
  delete on droplets, SSH keys, firewalls and tags, and read on regions and sizes, is enough.
- The benchmark job uses a GitHub environment named `benchmark`. Adding required reviewers to it
  makes every run, including release runs, wait for approval before it spends money. The token is
  not an environment secret, so the teardown job (which has no environment) never waits for an
  approval before it deletes droplets.
- The jobs have `contents: read`; only the job that uploads to the release gets `contents: write`.

### From a laptop

`benchmarks/do/run.sh` runs the same `cluster.sh` steps from a developer's machine with their own
token: it builds warp for the droplet and for the machine itself, lets the storage hosts pull a
published image (`--image`) or uploads a local amd64 image (`--local-image`), and tears down from
an `EXIT` trap, so success, failure and Ctrl-C all delete the droplets. SSH is allowed only from
the machine's public address at the start. Its archive has the same layout and name as the
workflow's, so it can be attached to a release with `gh release upload` and then serves as a
baseline.

## 8. Local mode

`benchmarks/local.sh` starts the same services with the same scripts on one Docker host: ZooKeeper,
three bookies, three nodes and three gateways, each instance on its own ports. It then runs a
profile against them, summarizes and tears down. Numbers from one machine are not comparable with
cluster runs. Local mode exists to test the harness and to try a workload quickly.

## 9. Tuning sets

A tuning set (`benchmarks/tunings/NAME.conf`) changes settings for one run, so a setting can be
A/B tested against the shipped defaults before anyone recommends it. Each line names a role and one
setting: container environment for `node`, `gateway` or `bookie` (Candybox's `CANDYBOX_*` keys,
BookKeeper's `BK_*` keys, JVM options through `CANDYBOX_EXTRA_OPTS`), or a kernel setting applied
with `sysctl` on every droplet (`sysctl`) or only on the load client (`client`). The workflow
(`tuning` input), `do/run.sh` and `local.sh` (`--tuning`) apply them; `local.sh` skips kernel
settings because the machine is shared. The summary lists every setting, a tuned run's label ends in
the set's name, and the workflow refuses to `publish` a tuned run.

Only fair settings qualify: ones an operator could run in production without weakening a guarantee
(§2). Never as a tuning set: turning off the journal fsync, lowering replication or quorums,
turning off SigV4 or payload hashing, or sizing data to fit a cache.

Sets provided: `partitions-24`, `memtable-32m`, `bookie-threads`, `kernel-net`, `zgc`, and `tuned`
(the first four together). `benchmarks/README.md` explains each.

First evidence (2026-12-13): every set except `kernel-net` ran once against two default runs on a
single 4-CPU machine with `local.sh`. The two default runs differed by up to 19% in throughput, and
no set moved outside that range; the machine was CPU-bound with ten JVMs and warp on it, which hides
what these settings change. So nothing is recommended yet. The next step is A/B runs on the default
droplet sizes, at least two per variant, and only a setting that beats the run-to-run spread there
goes into `OPERATIONS.md` as a recommendation.

## 10. Acceptance scenarios

1. A `quick` ad hoc run on a branch creates five droplets, produces `summary.md` with non-zero
   throughput and zero errors for every test, uploads the artifact and leaves no droplets, firewall
   or SSH key behind.
2. A release run publishes `candybox-benchmark-<version>.tar.gz` on that release, and its summary
   compares with the previous release that has results.
3. A run that fails half way (for example, a node never becomes ready) still tears everything down,
   and the artifact holds the logs collected so far.
4. Cancelling a run from the Actions tab tears everything down.
5. Without the token secret, the workflow ends successfully with a notice and creates nothing.
6. `benchmarks/local.sh quick` passes on a developer machine with Docker.
7. A size not offered in the selected region fails the run before any droplet is created.

## 11. Decisions

Recorded on 2026-12-13:

- **Sizes and region** are the defaults in §3: three `so-4vcpu-32gb` storage hosts, a `c-8` client
  and an `s-2vcpu-4gb` ZooKeeper host, in `nyc1` (changed from `nyc3`, which does not offer them).
- **Every run needs approval.** The `benchmark` environment has required reviewers, so release runs
  wait for approval as well. Laptop runs use the developer's own token and need none.
- **Results are stored with the release** they measure, as the `candybox-benchmark-<version>.tar.gz`
  asset. Ad hoc runs keep only the 90-day workflow artifact.
- **Only the newest release is benchmarked** for now: 0.1.2 by hand (its *Release* run predates the
  workflow), then each new release automatically. Older releases are not backfilled.
- **Runtime is Docker** with host networking and bind mounts, as explained in §3.

## 12. Later work

- Other systems: add `benchmarks/systems/<name>/deploy.sh` beside Candybox's, run the same profile
  on the same droplets one system after another, wiping the disks in between.
- A trend page on the docs site built from the release assets.
- Regression thresholds, once there are enough runs to measure noise.
- Pre-create warp's buckets and wait for their partitions to settle, as OpsBench does: today the
  first seconds of each 3-minute warp test include the new bucket's partition handovers.
- A topology with separate bookie and node hosts.
