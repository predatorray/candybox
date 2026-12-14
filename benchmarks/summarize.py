#!/usr/bin/env python3
"""Summarizes one benchmark run and optionally compares it with a baseline run.

    summarize.py RESULTS_DIR [--baseline DIR_OR_SUMMARY_JSON] [--warp PATH]

Reads RESULTS_DIR/tests.tsv, decodes each test's warp data with `warp analyze --json`, reads the
host records under RESULTS_DIR/env/ and writes RESULTS_DIR/summary.json and RESULTS_DIR/summary.md.
With --baseline, summary.md also shows the change against that run's summary.json.

Latency figures follow warp's own report: warp splits a run into segments, and the figures are the
mean over segments of each segment's average and percentiles.

Standard library only, so it runs on any machine with Python 3.8 or later.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys

MIB = 1024 * 1024


def warp_analyze(warp, data_file):
    out = subprocess.run([warp, "analyze", "--json", "--no-color", data_file],
                         check=True, capture_output=True, text=True).stdout
    return json.loads(out)


def mean(values):
    values = [v for v in values if v is not None]
    return sum(values) / len(values) if values else None


def latency(op_data):
    """Mean over segments of the per-segment latency figures, in milliseconds."""
    singles, multis = [], []
    for segments in (op_data.get("requests_by_client") or {}).values():
        for seg in segments or []:
            single = seg.get("single_sized_requests")
            if single and not single.get("skipped") and single.get("requests", 0) > 0:
                singles.append(single)
            multi = seg.get("multi_sized_requests")
            if multi and not multi.get("skipped") and multi.get("requests", 0) > 0:
                multis.append(multi)
    if singles:
        ttfb = [s["first_byte"] for s in singles if s.get("first_byte")]
        return {
            "avg_ms": mean(s.get("dur_avg_millis") for s in singles),
            "p50_ms": mean(s.get("dur_median_millis") for s in singles),
            "p90_ms": mean(s.get("dur_90_millis") for s in singles),
            "p99_ms": mean(s.get("dur_99_millis") for s in singles),
            "ttfb_p50_ms": mean(t.get("median_millis") for t in ttfb) if ttfb else None,
        }
    if multis:
        sizes = [b for m in multis for b in m.get("by_size") or []]
        return {"avg_ms": mean(b.get("avg_duration_millis") for b in sizes)}
    return {}


def summarize_test(name, analysis):
    rows = []
    for op, data in sorted((analysis.get("by_op_type") or {}).items()):
        tp = data.get("throughput") or {}
        seconds = (tp.get("measure_duration_millis") or 0) / 1000.0
        row = {
            "test": name,
            "op": op,
            "concurrency": data.get("concurrency"),
            "requests": data.get("total_requests"),
            "errors": data.get("total_errors", 0),
            "seconds": seconds,
            "ops_per_s": tp.get("ops", 0) / seconds if seconds else None,
            "objects_per_s": tp.get("objects", 0) / seconds if seconds else None,
            "mib_per_s": tp.get("bytes", 0) / MIB / seconds if seconds else None,
        }
        row.update(latency(data))
        rows.append(row)
    return rows


def read_text(path):
    try:
        with open(path, encoding="utf-8") as f:
            return f.read()
    except OSError:
        return None


def read_json(path):
    text = read_text(path)
    if text is None:
        return None
    try:
        return json.loads(text)
    except ValueError:
        return None


def host_env(host_dir):
    env = {}
    sysinfo = read_text(os.path.join(host_dir, "sysinfo.txt")) or ""
    for key, pattern in (("cpu_model", r"^Model name:\s*(.+)$"),
                         ("vcpus", r"^CPU\(s\):\s*(\d+)$")):
        m = re.search(pattern, sysinfo, re.MULTILINE)
        if m:
            env[key] = m.group(1).strip()
    m = re.search(r"^Mem:\s+(\d+)", sysinfo, re.MULTILINE)
    if m:
        env["memory_gib"] = round(int(m.group(1)) / 1024 ** 3, 1)
    fio = read_json(os.path.join(host_dir, "fio.json"))
    if fio and fio.get("jobs"):
        job = fio["jobs"][0]
        env["fsync_write_iops"] = round(job.get("write", {}).get("iops", 0))
        pct = (job.get("sync", {}).get("lat_ns", {}).get("percentile") or {})
        if "99.000000" in pct:
            env["fsync_p99_ms"] = round(pct["99.000000"] / 1e6, 3)
    iperf = read_json(os.path.join(host_dir, "iperf3.json"))
    if iperf:
        # One iperf3 result per storage host, keyed by target.
        env["network_gbps"] = {
            target: round(r["end"]["sum_received"]["bits_per_second"] / 1e9, 2)
            for target, r in iperf.items()
            if isinstance(r, dict) and "end" in r
        }
    return env


def read_tests(results):
    tests = []
    path = os.path.join(results, "tests.tsv")
    text = read_text(path)
    if text is None:
        return tests
    lines = text.splitlines()
    for line in lines[1:]:
        parts = line.split("\t")
        if len(parts) >= 5:
            tests.append({"name": parts[0], "status": int(parts[1]), "start": parts[2],
                          "end": parts[3], "args": parts[4]})
    return tests


def load_baseline(path):
    if os.path.isdir(path):
        path = os.path.join(path, "summary.json")
    data = read_json(path)
    if data is None:
        raise SystemExit("baseline summary not readable: %s" % path)
    return data


def fmt(value, digits=1):
    if value is None:
        return "–"
    if isinstance(value, float):
        if 0 < abs(value) < 10 and digits < 2:
            digits = 2
        return ("%%.%df" % digits) % value
    return str(value)


def pct_change(new, old):
    if new is None or old in (None, 0):
        return None
    return (new - old) / old * 100.0


def fmt_change(change, lower_is_better=False):
    if change is None:
        return "–"
    better = change < 0 if lower_is_better else change > 0
    mark = "" if abs(change) < 5 else (" ✅" if better else " ⚠️")
    return "%+.1f%%%s" % (change, mark)


def markdown(summary, baseline):
    meta = summary.get("meta") or {}
    lines = ["# Candybox benchmark: %s" % (meta.get("label") or meta.get("ref") or "local run"), ""]
    facts = [("Ref", meta.get("ref")), ("Commit", meta.get("commit")),
             ("Profile", meta.get("profile")), ("Tuning", meta.get("tuning")),
             ("Mode", meta.get("mode")),
             ("Region", meta.get("region")), ("Storage hosts", meta.get("storage_size")),
             ("Client host", meta.get("client_size")), ("warp", meta.get("warp_version")),
             ("Started", meta.get("started_at"))]
    for key, value in facts:
        if value:
            lines.append("- **%s:** `%s`" % (key, value))
    for setting in meta.get("tuning_settings") or []:
        lines.append("  - `%s`" % setting)
    lines.append("")

    failed = [t["name"] for t in summary["tests"] if t["status"] != 0]
    errors = [r for r in summary["results"] if r.get("errors")]
    if failed:
        lines += ["> **Failed tests:** %s (see `warp/<test>.txt`)" % ", ".join(failed), ""]
    if errors:
        lines += ["> **Requests with errors:** %s" % ", ".join(
            "%s %s: %d" % (r["test"], r["op"], r["errors"]) for r in errors), ""]

    lines += ["## Results", "",
              "| Test | Op | Conc. | ops/s | MiB/s | avg ms | p50 ms | p90 ms | p99 ms | Errors |",
              "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for r in summary["results"]:
        lines.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            r["test"], r["op"], fmt(r.get("concurrency")), fmt(r.get("ops_per_s")),
            fmt(r.get("mib_per_s")), fmt(r.get("avg_ms")), fmt(r.get("p50_ms")),
            fmt(r.get("p90_ms")), fmt(r.get("p99_ms")), fmt(r.get("errors"))))
    lines.append("")

    if baseline is not None:
        bmeta = baseline.get("meta") or {}
        lines += ["## Compared with %s" % (bmeta.get("label") or bmeta.get("ref") or "baseline"), ""]
        notes = environment_differences(summary, baseline)
        if notes:
            lines += ["> The runs differ in hardware or settings, so part of any change comes from "
                      "that: %s." % "; ".join(notes), ""]
        old = {(r["test"], r["op"]): r for r in baseline.get("results") or []}
        lines += ["Changes of 5% or more are marked. Single runs vary; treat small changes as noise.",
                  "",
                  "| Test | Op | ops/s | Δ ops/s | p50 ms | Δ p50 | p99 ms | Δ p99 |",
                  "|---|---|---:|---:|---:|---:|---:|---:|"]
        for r in summary["results"]:
            b = old.get((r["test"], r["op"]))
            if b is None:
                lines.append("| %s | %s | %s | new | %s | new | %s | new |" % (
                    r["test"], r["op"], fmt(r.get("ops_per_s")), fmt(r.get("p50_ms")),
                    fmt(r.get("p99_ms"))))
                continue
            lines.append("| %s | %s | %s | %s | %s | %s | %s | %s |" % (
                r["test"], r["op"], fmt(r.get("ops_per_s")),
                fmt_change(pct_change(r.get("ops_per_s"), b.get("ops_per_s"))),
                fmt(r.get("p50_ms")),
                fmt_change(pct_change(r.get("p50_ms"), b.get("p50_ms")), lower_is_better=True),
                fmt(r.get("p99_ms")),
                fmt_change(pct_change(r.get("p99_ms"), b.get("p99_ms")), lower_is_better=True)))
        lines.append("")

    lines += ops_markdown(summary.get("ops") or {})

    lines += ["## Hosts", "", "| Host | CPU | vCPUs | Memory GiB | fsync IOPS | fsync p99 ms | Network Gbps |",
              "|---|---|---:|---:|---:|---:|---|"]
    for host, env in sorted((summary.get("env") or {}).items()):
        net = env.get("network_gbps")
        lines.append("| %s | %s | %s | %s | %s | %s | %s |" % (
            host, env.get("cpu_model", "–"), env.get("vcpus", "–"), fmt(env.get("memory_gib")),
            fmt(env.get("fsync_write_iops")), fmt(env.get("fsync_p99_ms"), 3),
            ", ".join("%s: %s" % kv for kv in sorted(net.items())) if net else "–"))
    lines.append("")
    return "\n".join(lines)


def human_size(n):
    for unit, shift in (("GiB", 30), ("MiB", 20), ("KiB", 10)):
        if n >= 1 << shift and n % (1 << shift) == 0:
            return "%d %s" % (n >> shift, unit)
    return "%d B" % n


def fmt_ms(v):
    if v is None:
        return "–"
    return "%.1f s" % (v / 1000.0) if v >= 1000 else "%.1f ms" % v


def ops_markdown(ops):
    """Tables for the operations whose cost should stay flat as the data grows."""
    if not ops:
        return []
    lines = ["## Operations that should not grow with the data", "",
             "Native-client timings (`ops/OpsBench.java`). Each table puts the operation next to "
             "the one that does grow with the data, from the same run.", ""]
    for name, data in sorted(ops.items()):
        test = data.get("test")
        rows = data.get("results") or []
        if (data.get("settle_ms") or 0) < 0:
            lines += ["> `%s`: the bucket's partitions were still moving when timing started, "
                      "so these timings may include partition handovers." % name, ""]
        if data.get("placement_changed"):
            lines += ["> `%s`: some of the bucket's partitions changed owner during the test, "
                      "so these timings may include partition handovers." % name, ""]
        if test == "copy":
            lines += ["### Copy (`%s`)" % name, "",
                      "| Object size | Upload (grows with size) | Copy p50 | Copy p90 | Copy max |",
                      "|---:|---:|---:|---:|---:|"]
            for r in rows:
                c = r.get("copy") or {}
                lines.append("| %s | %s | %s | %s | %s |" % (
                    human_size(r["size_bytes"]), fmt_ms(r.get("upload_ms")), fmt_ms(c.get("p50_ms")),
                    fmt_ms(c.get("p90_ms")), fmt_ms(c.get("max_ms"))))
        elif test == "rename":
            lines += ["### Rename (`%s`)" % name, "",
                      "| Object size | Upload (grows with size) | Same partition p50 | p90 | Other partition p50 | p90 |",
                      "|---:|---:|---:|---:|---:|---:|"]
            for r in rows:
                same, cross = r.get("same_partition") or {}, r.get("cross_partition") or {}
                lines.append("| %s | %s | %s | %s | %s | %s |" % (
                    human_size(r["size_bytes"]), fmt_ms(r.get("upload_ms")),
                    fmt_ms(same.get("p50_ms")), fmt_ms(same.get("p90_ms")),
                    fmt_ms(cross.get("p50_ms")), fmt_ms(cross.get("p90_ms"))))
        elif test == "delete-prefix":
            k = data.get("key_by_key") or {}
            lines += ["### Delete by prefix (`%s`)" % name, "",
                      "One-by-one deletion measured at %s keys/s (%s keys, %s threads); the last "
                      "column extrapolates it." % (fmt(k.get("keys_per_second"), 0), k.get("keys"),
                                                   k.get("threads")), "",
                      "| Keys | Write them | Delete the prefix | List after | Delete one by one (est.) |",
                      "|---:|---:|---:|---:|---:|"]
            for r in rows:
                lines.append("| %s | %s | %s | %s | %s |" % (
                    "{:,}".format(r["keys"]), fmt_ms(r.get("load_ms")),
                    fmt_ms(r.get("delete_prefix_ms")), fmt_ms(r.get("list_after_ms")),
                    fmt_ms(r.get("key_by_key_estimate_ms"))))
        placement = data.get("partitions_per_node")
        if placement:
            lines += ["", "Bucket partitions per node: %s." % ", ".join(
                "node %s: %s" % kv for kv in sorted(placement.items()))]
        lines.append("")
    return lines


def environment_differences(summary, baseline):
    notes = []
    meta, bmeta = summary.get("meta") or {}, baseline.get("meta") or {}
    for key, label in (("mode", "mode"), ("profile", "profile"), ("tuning", "tuning"),
                       ("region", "region"),
                       ("storage_size", "storage size"), ("client_size", "client size"),
                       ("warp_version", "warp version")):
        if meta.get(key) != bmeta.get(key):
            notes.append("%s %s vs %s" % (label, bmeta.get(key), meta.get(key)))
    cpus = sorted({e.get("cpu_model") for e in (summary.get("env") or {}).values()} - {None})
    bcpus = sorted({e.get("cpu_model") for e in (baseline.get("env") or {}).values()} - {None})
    if cpus != bcpus:
        notes.append("CPU models %s vs %s" % (", ".join(bcpus) or "unknown", ", ".join(cpus) or "unknown"))
    return notes


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("results")
    parser.add_argument("--baseline")
    parser.add_argument("--warp", default=os.environ.get("WARP") or shutil.which("warp"))
    args = parser.parse_args()
    if not args.warp:
        raise SystemExit("warp not found; pass --warp or set WARP")

    tests = read_tests(args.results)
    results, problems, ops = [], [], {}
    for test in tests:
        if test["args"].startswith("ops "):
            data = read_json(os.path.join(args.results, "ops", test["name"] + ".json"))
            if data is not None:
                ops[test["name"]] = data
            elif test["status"] == 0:
                problems.append("%s: no ops data" % test["name"])
            continue
        data = os.path.join(args.results, "warp", test["name"] + ".json.zst")
        if not os.path.exists(data):
            if test["status"] == 0:
                problems.append("%s: no warp data" % test["name"])
            continue
        try:
            results += summarize_test(test["name"], warp_analyze(args.warp, data))
        except (subprocess.CalledProcessError, ValueError) as e:
            problems.append("%s: cannot analyze (%s)" % (test["name"], e))

    env_dir = os.path.join(args.results, "env")
    env = {}
    if os.path.isdir(env_dir):
        for host in sorted(os.listdir(env_dir)):
            env[host] = host_env(os.path.join(env_dir, host))

    summary = {
        "format": 1,
        "meta": read_json(os.path.join(args.results, "meta.json")) or {},
        "env": env,
        "tests": tests,
        "results": results,
        "ops": ops,
        "problems": problems,
    }
    baseline = load_baseline(args.baseline) if args.baseline else None
    with open(os.path.join(args.results, "summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, sort_keys=True)
        f.write("\n")
    with open(os.path.join(args.results, "summary.md"), "w", encoding="utf-8") as f:
        f.write(markdown(summary, baseline))
    for problem in problems:
        print("summarize: %s" % problem, file=sys.stderr)
    if not tests:
        print("summarize: no tests recorded in %s" % args.results, file=sys.stderr)
        return 1
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
