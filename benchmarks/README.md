# Benchmarks

S3 performance benchmarks for Candybox, driven by [warp](https://github.com/minio/warp). The design
and the reasons behind it are in [BENCHMARK_PLAN.md](../BENCHMARK_PLAN.md). This page covers how to
run a benchmark and how to read the results.

There are three ways to run one:

- **On DigitalOcean, from GitHub**, through the *Benchmark* workflow. It creates five droplets (one
  ZooKeeper host, three storage hosts each running a bookie, a node and an S3 gateway, and one load
  client), runs a profile and deletes the droplets. Every release runs the `standard` profile and
  attaches the results to the GitHub Release. These are the numbers to compare.
- **On DigitalOcean, from your machine**, with `benchmarks/do/run.sh`. Same droplets, same steps,
  driven over SSH from your laptop. No GitHub approval is involved, because the token is yours.
- **Locally**, with `benchmarks/local.sh`. It starts the same services on one Docker host. Use it to
  check the harness or try a workload. Numbers from one machine are not comparable with cluster runs.

Every service runs in a Docker container with host networking: the Candybox node image (the same
image the release publishes, or one built from the ref), and the official BookKeeper and ZooKeeper
images. Data directories are bind-mounted from the droplet's local disk. Host networking and bind
mounts keep Docker off the data path, so the numbers match a bare-metal install of the same JVMs;
the plan (§3) explains why Docker rather than the release tarball.

Nothing runs on a schedule. The only scheduled job is the *Benchmark sweeper*, which deletes leftover
droplets and never starts a benchmark.

## One-time setup

1. Create a DigitalOcean API token. A custom-scoped token needs create, read and delete access for
   droplets, SSH keys, firewalls and tags, and read access for regions and sizes.
2. In the GitHub repository, add it as the **repository** secret `DIGITALOCEAN_ACCESS_TOKEN`
   (*Settings* → *Secrets and variables* → *Actions*). It is deliberately not an environment secret:
   the teardown job has no environment, so it can always delete the droplets.
3. Require approval for every run: *Settings* → *Environments* → *New environment*, name it
   `benchmark`, tick *Required reviewers* and add yourself (and anyone else who may approve). Under
   *Deployment branches and tags*, you can also limit it to `main`. From then on every run, including
   the ones the *Release* workflow starts, waits on the run page for *Review deployments* →
   *Approve and deploy* before any droplet is created. If the environment does not exist, GitHub
   creates it on the first run without reviewers, and that run starts without approval, so create
   it first.

Without the secret, the workflow ends successfully with a notice and creates nothing.

## Running on DigitalOcean

Open *Actions* → *Benchmark* → *Run workflow*. The branch you pick supplies the harness (normally
`main`). The inputs:

| Input | Default | Meaning |
|---|---|---|
| `ref` | the selected branch | Tag, branch or commit to benchmark |
| `image` | (empty) | Node image the droplets pull. Empty: a release tag's published `zetaplusae/candybox:X.Y.Z`; a branch or commit is built from source |
| `profile` | `quick` | `quick` (about 5 minutes of load) or `standard` (about 65 minutes) |
| `tuning` | `default` | A [tuning set](#tuning-sets); `default` is the shipped settings |
| `baseline` | latest release with results | Release tag to compare with; `none` for no comparison |
| `publish` | off | Upload the results to the release named by `ref` (a release tag) |
| `region` | `nyc1` | DigitalOcean region |
| `storage-size` | `so-4vcpu-32gb` | Size of the three storage hosts |
| `client-size` | `c-8` | Size of the load client |
| `meta-size` | `s-2vcpu-4gb` | Size of the ZooKeeper host |

The run fails before creating anything if a size is not offered in the region, or if the storage
size has less disk than the profile needs (300 GB for `standard`, 50 GB for `quick`): deleted objects
keep their space until Candybox's GC and BookKeeper's compaction reclaim it, and a full bookie stops
accepting writes. With the default sizes the cluster costs about $1.50 an hour at list prices: a
`quick` run costs well under $1 and a `standard` run (about 90 minutes in all) $2–3. The preflight
step prints the current hourly price of each size.

The *Release* workflow starts a `standard` run with `publish` on for each release. For now only the
newest release is benchmarked; older ones are not backfilled. To benchmark a release whose
*Release* run predates this workflow (0.1.2), run it by hand from `main` with `ref` set to its tag
(`v0.1.2`), `profile` `standard` and `publish` on.

### If something goes wrong

- The *Delete the droplets* job runs after every run, including failed and cancelled ones. Check
  that it passed.
- The sweeper deletes benchmark resources older than four hours every six hours. To clean up at
  once, run *Benchmark sweeper* by hand.
- Everything the harness creates is named or tagged `candybox-bench-<run id>`, so it is easy to find
  in the DigitalOcean console.
- Service logs of every host are in the results archive under `logs/`, also for failed runs.

## Running on DigitalOcean from a laptop

`benchmarks/do/run.sh` does what the workflow does, from your machine. It needs bash 4 or later
(macOS ships 3.2: `brew install bash`), `doctl`, `jq`, `curl`, `ssh`, Python 3.8+ and Go (it builds
warp, for the droplet and for your machine). Docker is needed only to upload an image you built.

```bash
export DIGITALOCEAN_ACCESS_TOKEN=dop_v1_...      # your token; doctl reads it from here
benchmarks/do/run.sh --image zetaplusae/candybox:0.1.2 --profile quick      # check it works (< $1)
benchmarks/do/run.sh --image zetaplusae/candybox:0.1.2 --profile standard   # the release benchmark
```

`--image` names a published image, which the droplets pull from Docker Hub, so nothing large is
uploaded from your machine. To test unreleased code, build an amd64 image and upload it instead
(slow on Apple Silicon, where the build is emulated, and the upload is a few hundred megabytes per
storage host):

```bash
docker build --platform linux/amd64 --target node -t candybox:mine .
benchmarks/do/run.sh --local-image candybox:mine --profile quick
```

Other options: `--region`, `--storage-size`, `--client-size`, `--meta-size` (same defaults as the
workflow), `--baseline DIR` to compare with an earlier run's results directory, `--out DIR`,
`--label NAME` and `--keep` to leave the droplets running for a look around (SSH key and inventory
are then kept in the temporary directory the script prints).

At the end it prints the summary and archive paths. When the image is a release version, it also
prints the command that attaches the archive to the release, for example
`gh release upload v0.1.2 benchmarks/results/candybox-benchmark-0.1.2.tar.gz`. The workflow
compares later releases with that archive.

Keep the machine awake and online for the whole run (`caffeinate -i benchmarks/do/run.sh ...` on
macOS): the script drives every step over SSH, and the firewall admits SSH only from the public
address the machine had at the start, so a VPN switch also breaks the run. The droplets are deleted
when the script ends, on success, failure or Ctrl-C. If the machine dies mid-run, the script printed
the command to delete them at the start (`BENCH_LABEL=candybox-bench-laptop-<time>
benchmarks/do/cluster.sh teardown`), and the *Benchmark sweeper* deletes them after four hours if the
repository has the same token.

## Running locally

Requirements: Docker (on Linux: host networking), bash 4.4+, `jq`, Python 3.8+, and warp built from
the pinned version:

```bash
go install github.com/minio/warp@v1.8.2          # version from benchmarks/versions.env
docker build --target node -t candybox:bench .   # or tag any Candybox image as candybox:bench
benchmarks/local.sh quick
```

`local.sh` starts ZooKeeper on 2181, bookies on 3181-3183, nodes on 9709/9719/9729 and gateways on
9711/9721/9731 (all with host networking), runs the profile, prints where the results are and
removes everything. `--keep` leaves the cluster running; `benchmarks/host/services.sh clean`
removes it later. `--tuning NAME` applies a [tuning set](#tuning-sets), without its kernel
settings. Set `WARP` if warp is not on your `PATH` and `CANDYBOX_IMAGE` to test another image.

`quick` runs on a laptop. `standard` writes tens of gigabytes per bookie (three bookies share your
disk here) and needs several gigabytes of memory; when the disk passes 95% use the bookies turn
read-only and the remaining tests fail with HTTP 500.

## Profiles

`profiles/quick.conf` and `profiles/standard.conf` list one test per line:

```
defaults --concurrent 32 --duration 3m
put-1m             put  --obj.size 1MiB
ops-copy           ops copy --sizes 1KiB,1MiB,64MiB,1GiB --repeat 20
```

A line whose subcommand is a warp command runs warp. A line whose subcommand is `ops` runs
`ops/OpsBench.java` instead (see [below](#copy-rename-and-prefix-delete)). The `defaults` line comes
before every warp test's own arguments, so a test can override it. Each test
writes to its own bucket. A discarded 30-second mixed warm-up runs before the first test. Changing a
profile changes what the numbers mean: say so in the pull request, and expect the comparison with
earlier releases to be off for the changed tests.

## Copy, rename and prefix delete

warp cannot measure Candybox's zero-copy copy and rename or its prefix delete: it has no CopyObject
test, and S3 has no rename or delete-by-prefix call. `ops/OpsBench.java` calls them through the
native client of the image under test and shows that their time does not grow with the data:

| Test | Measures | Next to |
|---|---|---|
| `ops copy --sizes 1KiB,...,1GiB --repeat 20` | Copy latency per object size | The upload time of that object |
| `ops rename --sizes ... --repeat 20` | Rename latency per size, same partition and other partition | The upload time |
| `ops delete-prefix --counts 1000,...,100000` | Time to delete a prefix of N keys with one call | N keys deleted one by one, extrapolated from a measured rate |

OpsBench creates its own bucket (8 partitions) and waits until its partitions have stopped moving
(every partition owned, no owner change for 10 s) before timing anything, because a partition does
not answer while it moves. The summary shows how many of the bucket's partitions each node held, and
warns only if one changed owner during the test.
It runs as `java OpsBench.java` in a JDK container (`JDK_IMAGE` in `versions.env`) with the client
jars copied out of the Candybox image, so it needs no build. To run one test by hand against a
running cluster:

```bash
benchmarks/ops/run-ops.sh --image candybox:bench --zk 127.0.0.1:2181 --out /tmp/copy.json \
  -- copy --sizes 1KiB,64MiB --repeat 10
```

The summary shows them under "Operations that should not grow with the data". They are not part of
the baseline comparison.

## Results

Each run produces `candybox-benchmark-<label>.tar.gz`, where the label is the version for release
runs and `<ref>-<commit>-run<id>` otherwise:

| Path | Content |
|---|---|
| `summary.md` | Results table, comparison with the baseline, host table |
| `summary.json` | The same data for tools |
| `meta.json` | Ref, commit, profile, region, sizes, pinned versions, run URL |
| `tests.tsv` | Each test's exit status, start and end time, and arguments |
| `warp/<test>.json.zst` | warp's own data; `warp analyze` and `warp cmp` read it |
| `warp/<test>.txt` | warp's printed report |
| `ops/<test>.json`, `ops/<test>.txt` | OpsBench's timings and log |
| `env/<host>/` | `sysinfo.txt`, `fio.json` (storage hosts), `iperf3.json` (client) |
| `logs/<host>/` | Docker logs of every service and the kernel log |

The job summary of the workflow run shows `summary.md`. To summarize again, or against another
baseline:

```bash
python3 benchmarks/summarize.py RESULTS_DIR --warp "$(command -v warp)" --baseline OTHER_RESULTS_DIR
```

Reading the numbers:

- Throughput is per test over the measured part of the run (warp drops the ramp-up). Latency is the
  mean over warp's time segments of each segment's figures, the same numbers warp prints.
- `fio` measures 4 KiB writes with an fsync each on the storage disk, about what the BookKeeper
  journal does. If fsync latency differs between two runs, write latency will too.
- `iperf3` measures the private network from the client to each storage host.
- The comparison marks changes of 5% or more. One run against one run is noisy, and DigitalOcean
  does not promise the same CPU model in every run, so the summary says when the hosts differ.

## Tuning sets

A tuning set changes Candybox, BookKeeper, JVM or kernel settings for one run, to find out whether
a setting is worth recommending. Release runs, and any run with `publish`, always use the shipped
settings, so release-to-release comparisons stay meaningful; the workflow refuses `publish` together
with a tuning set. A tuned run's label ends in the set's name, and its summary lists every setting.

Only fair settings belong here: ones an operator could use in production without weakening a
guarantee. Turning off fsync (`journalSyncData=false`), lowering the 3/3/2 replication quorums,
turning off SigV4 or payload hashing, and datasets sized to flatter a cache are not tuning sets.

| Set | Changes | Why |
|---|---|---|
| `partitions-24` | `partitions.per.box.default` 8 → 24 | Spread each bucket evenly over 3 nodes and over more write locks |
| `memtable-32m` | `memtable.flush.threshold.bytes` 4 MiB → 32 MiB | Fewer flushes and L0 tables under small-object writes |
| `bookie-threads` | BookKeeper add workers 1 → 4, read workers 8 → 16 | Keep a multi-core bookie from queueing on one add thread |
| `kernel-net` | `somaxconn`, SYN backlog, TCP buffer limits; wider client port range | Many concurrent connections |
| `zgc` | ZGC instead of G1 on nodes and gateways | Shorter GC pauses (p99) for more CPU |
| `tuned` | `partitions-24` + `memtable-32m` + `bookie-threads` + `kernel-net` | All throughput settings together |

Each file in `tunings/` explains its settings and their cost. The format is one setting per line:

```
node    CANDYBOX_PARTITIONS_PER_BOX_DEFAULT=24   # container environment of each node
gateway CANDYBOX_EXTRA_OPTS=-XX:+UseZGC          # ... of each gateway
bookie  BK_numAddWorkerThreads=4                 # ... of each bookie (BK_<bk_server.conf key>)
sysctl  net.core.somaxconn=4096                  # kernel setting on every droplet
client  net.ipv4.ip_local_port_range=10240 65535 # kernel setting on the load client only
```

To find out whether a set helps, run it against the shipped settings on the same sizes and profile,
more than once each, and compare (`--baseline`, or the workflow's comparison with the release):

```bash
benchmarks/do/run.sh --image zetaplusae/candybox:0.1.2 --profile standard --label ab-default
benchmarks/do/run.sh --image zetaplusae/candybox:0.1.2 --profile standard --tuning tuned \
  --baseline benchmarks/results/do-ab-default
```

### What the local A/B runs showed

Each set was run once, with two runs on the shipped settings (one first, one last), on one 4-CPU,
16 GB machine with `local.sh` and a 4-test profile (PUT 4 KiB and 1 MiB, GET 4 KiB, mixed 1 MiB;
40 s each at concurrency 32). Throughput in operations per second:

| Test | default (1st) | default (2nd) | partitions-24 | memtable-32m | bookie-threads | zgc |
|---|---:|---:|---:|---:|---:|---:|
| PUT 4 KiB | 618 | 619 | 541 | 529 | 551 | 584 |
| PUT 1 MiB | 109 | 96 | 99 | 106 | 86 | 105 |
| GET 4 KiB | 3136 | 2541 | 2520 | 2841 | 2956 | 2997 |
| mixed 1 MiB, GET | 129 | 127 | 135 | 135 | 123 | 138 |

The two default runs differ by up to 19%, and p99 latency varied by a factor of five between them,
so no set showed an effect larger than the noise. The machine was the limit: three bookies, three
nodes, three gateways, ZooKeeper and warp shared 4 CPUs (load average about 9), which hides
per-partition locking and flush costs, the things these sets change. The kernel settings could not
be compared because that machine already used those values. None of the sets is recommended yet;
the DigitalOcean A/B runs above are what can show a difference.

## Files

| File | Purpose |
|---|---|
| `versions.env` | Pinned warp, Go, BookKeeper and ZooKeeper versions |
| `host/services.sh` | Start, check and stop ZooKeeper, bookies, nodes and gateways on one host |
| `host/sysinfo.sh` | Host description and fio |
| `run-profile.sh` | Run a profile with warp |
| `summarize.py` | `summary.json` and `summary.md`, with an optional baseline |
| `local.sh` | Everything on one machine |
| `do/cluster.sh` | DigitalOcean driver: preflight, create, prepare, measure, start, run, collect, teardown, sweep |
| `do/run.sh` | All of the DigitalOcean steps from a laptop, with teardown on exit |
| `do/cloud-init.yaml` | First-boot setup of each droplet |
| `ops/OpsBench.java`, `ops/run-ops.sh` | Copy, rename and prefix-delete timings through the native client |
| `tunings/*.conf` | Tuning sets |
