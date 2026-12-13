# Benchmarks

S3 performance benchmarks for Candybox, driven by [warp](https://github.com/minio/warp). The design
and the reasons behind it are in [BENCHMARK_PLAN.md](../BENCHMARK_PLAN.md). This page covers how to
run a benchmark and how to read the results.

There are two ways to run one:

- **On DigitalOcean**, through the *Benchmark* GitHub workflow. It creates five droplets (one
  ZooKeeper host, three storage hosts each running a bookie, a node and an S3 gateway, and one load
  client), runs a profile and deletes the droplets. Every release runs the `standard` profile and
  attaches the results to the GitHub Release. These are the numbers to compare.
- **Locally**, with `benchmarks/local.sh`. It starts the same services on one Docker host. Use it to
  check the harness or try a workload. Numbers from one machine are not comparable with cluster runs.

Nothing runs on a schedule. The only scheduled job is the *Benchmark sweeper*, which deletes leftover
droplets and never starts a benchmark.

## One-time setup

1. Create a DigitalOcean API token. A custom-scoped token needs create, read and delete access for
   droplets, SSH keys, firewalls and tags, and read access for regions and sizes.
2. In the GitHub repository, add it as the **repository** secret `DIGITALOCEAN_ACCESS_TOKEN`
   (*Settings* → *Secrets and variables* → *Actions*). It is deliberately not an environment secret:
   the teardown job has no environment, so it can always delete the droplets.
3. Optional: to approve every run before it spends money, add required reviewers to the `benchmark`
   environment (*Settings* → *Environments*). The environment is created the first time the
   workflow runs. Release runs then wait for approval too.

Without the secret, the workflow ends successfully with a notice and creates nothing.

## Running on DigitalOcean

Open *Actions* → *Benchmark* → *Run workflow*. The branch you pick supplies the harness (normally
`main`). The inputs:

| Input | Default | Meaning |
|---|---|---|
| `ref` | the selected branch | Tag, branch or commit to build and benchmark |
| `profile` | `quick` | `quick` (about 5 minutes of load) or `standard` (about 65 minutes) |
| `baseline` | latest release with results | Release tag to compare with; `none` for no comparison |
| `publish` | off | Upload the results to the release named by `ref` (a release tag) |
| `region` | `nyc3` | DigitalOcean region |
| `storage-size` | `so-4vcpu-32gb` | Size of the three storage hosts |
| `client-size` | `c-8` | Size of the load client |
| `meta-size` | `s-2vcpu-4gb` | Size of the ZooKeeper host |

The run fails before creating anything if a size is not offered in the region, or if the storage
size has less disk than the profile needs (300 GB for `standard`, 50 GB for `quick`): deleted objects
keep their space until Candybox's GC and BookKeeper's compaction reclaim it, and a full bookie stops
accepting writes. With the default sizes the cluster costs about $1.50 an hour at list prices: a
`quick` run costs well under $1 and a `standard` run (about 90 minutes in all) $2–3. The preflight
step prints the current hourly price of each size.

The *Release* workflow starts a `standard` run with `publish` on for each release. To benchmark an
older release, run the workflow from `main` with `ref` set to its tag; add `publish` to attach the
results to that release.

### If something goes wrong

- The *Delete the droplets* job runs after every run, including failed and cancelled ones. Check
  that it passed.
- The sweeper deletes benchmark resources older than four hours every six hours. To clean up at
  once, run *Benchmark sweeper* by hand.
- Everything the harness creates is named or tagged `candybox-bench-<run id>`, so it is easy to find
  in the DigitalOcean console.
- Service logs of every host are in the results archive under `logs/`, also for failed runs.

## Running locally

Requirements: Docker, Python 3.8+, and warp built from the pinned version:

```bash
go install github.com/minio/warp@v1.8.2          # version from benchmarks/versions.env
docker build --target node -t candybox:bench .   # or tag any Candybox image as candybox:bench
benchmarks/local.sh quick
```

`local.sh` starts ZooKeeper on 2181, bookies on 3181-3183, nodes on 9709/9719/9729 and gateways on
9711/9721/9731 (all with host networking), runs the profile, prints where the results are and
removes everything. `--keep` leaves the cluster running; `benchmarks/host/services.sh clean`
removes it later. Set `WARP` if warp is not on your `PATH` and `CANDYBOX_IMAGE` to test another
image.

`quick` runs on a laptop. `standard` writes tens of gigabytes per bookie (three bookies share your
disk here) and needs several gigabytes of memory; when the disk passes 95% use the bookies turn
read-only and the remaining tests fail with HTTP 500.

## Profiles

`profiles/quick.conf` and `profiles/standard.conf` list one warp test per line:

```
defaults --concurrent 32 --duration 3m
put-1m   put  --obj.size 1MiB
```

The `defaults` line comes before every test's own arguments, so a test can override it. Each test
writes to its own bucket. A discarded 30-second mixed warm-up runs before the first test. Changing a
profile changes what the numbers mean: say so in the pull request, and expect the comparison with
earlier releases to be off for the changed tests.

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
| `do/cloud-init.yaml` | First-boot setup of each droplet |
