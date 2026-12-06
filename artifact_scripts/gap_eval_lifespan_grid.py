#!/usr/bin/env python3
"""
[GAP-REPS] Stage 6A: Full 5 x 5 Lifespan x ACK Coalescing Grid + Oblivious (OPS) Baseline.

Mirrors REPS paper §4.5.1 (Figures 12 & 13):
  - Topology : fat_tree_128_1os_2t_400g.topo (128 hosts, 2-tier, 400 Gbps, 8 us RTT)
  - Workload : perm_n128_s8388608.cm (128-flow 8 MiB permutation)
  - Scenarios:
      1. sym      : healthy symmetric fabric
      2. asym     : 4 ToR-0 uplinks degraded to 1/4 speed (-failed 4 -down_ratio 0.25)
      3. fail5pct : 5% failed cables (5_percent_failed_cables.txt + -disable_trim, shared cache)
  - ACK coalescing ratios : 1:1 (4000B), 2:1 (8000B), 4:1 (16000B), 8:1 (32000B), 16:1 (64000B)
  - Policies per ratio    : oblivious (OPS) + REPS L in {1, 2, 4, 8, 16}
  - Total                 : 3 x 5 x 6 = 90 runs (per seed)

Output layout (graph-ready, never overwrites policy_eval_smoke/):
  <out_dir>/
    runs/<run_name>.{log,csv,json}
    sim/<scenario>/failures_input/saved/...  (isolated failure placement cache)
    summary.csv                              (sorted by scenario, ack_ratio, algo, lifespan)

Examples (on CloudLab):
  python3 artifact_scripts/gap_eval_lifespan_grid.py --dry-run
  python3 artifact_scripts/gap_eval_lifespan_grid.py --jobs 16
  python3 artifact_scripts/gap_eval_lifespan_grid.py --scenarios sym asym --jobs 16
  python3 artifact_scripts/gap_eval_lifespan_grid.py --stage analyze
"""

import argparse
import csv
import json
import math
import re
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SIM = REPO / "htsim" / "sim"
DC = SIM / "datacenter"
TOPOS = DC / "topologies" / "reps"
CMS = DC / "connection_matrices"
FAILS = SIM / "failures_input"
DEFAULT_BIN = DC / "htsim_uec"

COMMON_400G_ARGS = [
    "-paths", "65535",
    "-sender_cc_only", "-sender_cc_algo", "mprdma",
    "-linkspeed", "400000",
    "-ecn", "25", "76",
    "-q", "101",
    "-cwnd", "152",
]

ACK_RATIOS = [
    (1, 4000),
    (2, 8000),
    (4, 16000),
    (8, 32000),
    (16, 64000),
]

LIFESPANS = [1, 2, 4, 8, 16]

SCENARIOS = {
    "sym": {
        "extra": [],
        "failures_input": None,
    },
    "asym": {
        "extra": ["-failed", "4", "-down_ratio", "0.25"],
        "failures_input": None,
    },
    "fail5pct": {
        "extra": ["-disable_trim"],
        "failures_input": FAILS / "5_percent_failed_cables.txt",
    },
}


def build_jobs(binary, out_dir, scenarios, seeds):
    topo = (TOPOS / "fat_tree_128_1os_2t_400g.topo").resolve()
    tm = (CMS / "perm_n128_s8388608.cm").resolve()
    expected_pkts = math.ceil(8_388_608 / 4096)
    jobs = []

    for scen_name in scenarios:
        scfg = SCENARIOS[scen_name]
        fpath = scfg["failures_input"].resolve() if scfg["failures_input"] else None
        if fpath and not fpath.exists():
            sys.exit(f"Missing failure file: {fpath}")
        scen_dir = out_dir / "sim" / scen_name

        for seed in seeds:
            for ratio, sack_bytes in ACK_RATIOS:
                # 1) Oblivious Packet Spraying (OPS) baseline
                entries = [("oblivious", 0, [])]
                # 2) REPS L in {1, 2, 4, 8, 16}
                for lv in LIFESPANS:
                    if lv == 1:
                        pargs = ["-reps_policy", "baseline", "-reps_ev_lifespan", "1", "-reps_ev_ttl_us", "0"]
                    else:
                        pargs = ["-reps_policy", "lifespan", "-reps_ev_lifespan", str(lv), "-reps_ev_ttl_us", "0"]
                    entries.append(("freezing", lv, pargs))

                for algo, lv, pargs in entries:
                    tag = "ops" if algo == "oblivious" else f"reps_L{lv}"
                    name = f"{scen_name}__ack{ratio:02d}to1__{tag}__s{seed}"
                    csv_path = out_dir / "runs" / f"{name}.csv"
                    cmd = (
                        [str(binary), "-topo", str(topo), "-tm", str(tm),
                         "-end", "90000", "-seed", str(seed),
                         "-sack_threshold", str(sack_bytes),
                         "-load_balancing_algo", algo]
                        + COMMON_400G_ARGS
                        + list(scfg["extra"])
                        + (["-failures_input", str(fpath), "-other_location"] if fpath else [])
                        + pargs
                        + ["-reps_stats_csv", str(csv_path)]
                    )
                    jobs.append({
                        "scenario": scen_name,
                        "ack_ratio": ratio,
                        "sack_threshold_bytes": sack_bytes,
                        "algo": "oblivious" if algo == "oblivious" else "reps",
                        "lifespan": lv,
                        "ttl_us": 0.0,
                        "seed": seed,
                        "tag": tag,
                        "name": name,
                        "cmd": cmd,
                        "scen_dir": scen_dir,
                        "cwd": scen_dir / name,
                        "csv_path": csv_path,
                        "has_failures": fpath is not None,
                        "expected_flow_pkts": expected_pkts,
                    })
    return jobs


def run_one(job, out_dir, timeout_s, dry_run):
    log_path = out_dir / "runs" / f"{job['name']}.log"
    meta_path = out_dir / "runs" / f"{job['name']}.json"
    if dry_run:
        print("  $ " + " ".join(job["cmd"]))
        return 0, 0.0

    job["cwd"].mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    with open(log_path, "w") as log:
        try:
            rc = subprocess.run(
                job["cmd"], cwd=job["cwd"], stdout=log, stderr=subprocess.STDOUT,
                timeout=timeout_s,
            ).returncode
        except subprocess.TimeoutExpired:
            rc = "timeout"
    dt = time.time() - t0
    meta = {
        "scenario": job["scenario"], "ack_ratio": job["ack_ratio"],
        "sack_threshold_bytes": job["sack_threshold_bytes"],
        "algo": job["algo"], "lifespan": job["lifespan"], "seed": job["seed"],
        "name": job["name"], "rc": rc, "wall_s": round(dt, 2),
        "cmd": job["cmd"], "cwd": str(job["cwd"]),
    }
    meta_path.write_text(json.dumps(meta, indent=2))
    return rc, dt


def stage_run(jobs, out_dir, max_jobs, timeout_s, dry_run, fresh_failures):
    (out_dir / "runs").mkdir(parents=True, exist_ok=True)
    print(f"[6A run] total jobs = {len(jobs)}  max_workers = {max_jobs}")

    for j in jobs:
        if j["has_failures"] and not dry_run:
            cache = j["scen_dir"] / "failures_input" / "saved"
            if fresh_failures and cache.exists():
                shutil.rmtree(cache)
            cache.mkdir(parents=True, exist_ok=True)

    # Prime failure placement cache once per failure scenario (using reps L=1 at 1:1)
    phase1, seen = [], set()
    for j in jobs:
        if j["has_failures"] and j["scen_dir"] not in seen and j["algo"] == "reps" and j["lifespan"] == 1:
            seen.add(j["scen_dir"])
            cache = j["scen_dir"] / "failures_input" / "saved"
            if dry_run or not any(cache.glob("saved_*")):
                phase1.append(j)
    phase2 = [j for j in jobs if j not in phase1]

    t_start = time.time()
    with ThreadPoolExecutor(max_workers=max(1, max_jobs)) as ex:
        if phase1:
            print(f"[6A run] priming failure caches ({len(phase1)} runs)")
            for j, f in [(j, ex.submit(run_one, j, out_dir, timeout_s, dry_run)) for j in phase1]:
                rc, dt = f.result()
                if not dry_run:
                    print(f"  done {j['name']:42s} rc={rc} ({dt:.1f}s)")
        if phase2:
            print(f"[6A run] executing main grid ({len(phase2)} runs)")
            done_cnt = 0
            futs = [(j, ex.submit(run_one, j, out_dir, timeout_s, dry_run)) for j in phase2]
            for j, f in futs:
                rc, dt = f.result()
                done_cnt += 1
                if not dry_run:
                    print(f"  [{done_cnt:2d}/{len(phase2)}] {j['name']:42s} rc={rc} ({dt:.1f}s)")
    if not dry_run:
        print(f"[6A run] finished all {len(jobs)} runs in {time.time() - t_start:.1f}s")


def percentile(sorted_vals, pct):
    if not sorted_vals:
        return float("nan")
    idx = (len(sorted_vals) - 1) * (pct / 100.0)
    lo = int(math.floor(idx))
    hi = int(math.ceil(idx))
    if lo == hi:
        return sorted_vals[lo]
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (idx - lo)


def parse_job(job, out_dir):
    log_path = out_dir / "runs" / f"{job['name']}.log"
    meta_path = out_dir / "runs" / f"{job['name']}.json"
    if not log_path.exists():
        return None

    text = log_path.read_text(errors="replace")
    fcts = [float(m.group(1)) for m in re.finditer(r"finished at ([0-9.]+)\s+flowSize", text)]
    drop_match = re.search(r"Total number of dropped packets:\s*(\d+)", text)
    fg_drops = int(drop_match.group(1)) if drop_match else None

    reuse_hits = rand_evs = ack_ecn = ack_no_ecn = freeze_entries = freeze_exits = 0
    extra_sends = unfinished = 0
    csv_fcts = []
    if job["csv_path"].exists():
        with open(job["csv_path"], newline="") as f:
            for row in csv.DictReader(f):
                reuse_hits += int(row.get("cache_reuses", 0))
                rand_evs += int(row.get("random_ev_packets", 0))
                ack_ecn += int(row.get("ack_ecn", 0))
                ack_no_ecn += int(row.get("ack_no_ecn", 0))
                freeze_entries += int(row.get("freeze_entries", 0))
                freeze_exits += int(row.get("freeze_exits", 0))
                fin = float(row["finish_time_us"])
                st = float(row["start_time_us"])
                if fin < 0:
                    unfinished += 1
                else:
                    csv_fcts.append(fin - st)
                sent = int(row.get("packets_sent", 0))
                if sent > job["expected_flow_pkts"]:
                    extra_sends += sent - job["expected_flow_pkts"]

    if not fcts and csv_fcts:
        fcts = csv_fcts
    fcts.sort()

    wall_s = 0.0
    if meta_path.exists():
        wall_s = json.loads(meta_path.read_text()).get("wall_s", 0.0)

    return {
        "scenario": job["scenario"],
        "ack_ratio": job["ack_ratio"],
        "sack_threshold_bytes": job["sack_threshold_bytes"],
        "algo": job["algo"],
        "lifespan": job["lifespan"],
        "ttl_us": job["ttl_us"],
        "seed": job["seed"],
        "n_flows": len(fcts),
        "unfinished": unfinished,
        "avg_fct_us": round(sum(fcts) / len(fcts), 3) if fcts else float("nan"),
        "median_fct_us": round(percentile(fcts, 50.0), 3),
        "p95_fct_us": round(percentile(fcts, 95.0), 3),
        "p99_fct_us": round(percentile(fcts, 99.0), 3),
        "max_fct_us": round(fcts[-1], 3) if fcts else float("nan"),
        "drops": fg_drops if fg_drops is not None else extra_sends,
        "reuse_hits": reuse_hits,
        "rand_evs": rand_evs,
        "ack_ecn": ack_ecn,
        "ack_no_ecn": ack_no_ecn,
        "freeze_entries": freeze_entries,
        "freeze_exits": freeze_exits,
        "wall_s": wall_s,
    }


def print_pivot(rows, scenario, metric, title):
    cols = [("oblivious", 0, "OPS")] + [("reps", lv, f"L={lv}") for lv in LIFESPANS]
    lookup = {(r["ack_ratio"], r["algo"], r["lifespan"]): r[metric] for r in rows if r["scenario"] == scenario}
    print(f"\n--- {scenario}: {title} ---")
    header = f"{'ACK Ratio':>10s} " + " ".join(f"{lbl:>10s}" for _, _, lbl in cols)
    print(header)
    print("-" * len(header))
    for ratio, _ in ACK_RATIOS:
        vals = []
        for algo, lv, _ in cols:
            v = lookup.get((ratio, algo, lv))
            if v is None:
                vals.append(f"{'--':>10s}")
            elif isinstance(v, int):
                vals.append(f"{v:10d}")
            else:
                vals.append(f"{v:10.1f}")
        print(f"{f'{ratio}:1':>10s} " + " ".join(vals))


def stage_analyze(jobs, out_dir, scenarios):
    rows = [m for j in jobs if (m := parse_job(j, out_dir)) is not None]
    # Strict deterministic sort order for plotting scripts
    scen_order = {s: idx for idx, s in enumerate(SCENARIOS.keys())}
    rows.sort(key=lambda r: (
        scen_order.get(r["scenario"], 99),
        r["seed"],
        r["ack_ratio"],
        0 if r["algo"] == "oblivious" else 1,
        r["lifespan"],
    ))

    summary_csv = out_dir / "summary.csv"
    summary_csv.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "scenario", "ack_ratio", "sack_threshold_bytes", "algo", "lifespan", "ttl_us", "seed",
        "n_flows", "unfinished", "avg_fct_us", "median_fct_us", "p95_fct_us", "p99_fct_us",
        "max_fct_us", "drops", "reuse_hits", "rand_evs", "ack_ecn", "ack_no_ecn",
        "freeze_entries", "freeze_exits", "wall_s",
    ]
    with open(summary_csv, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)

    for scen in scenarios:
        print_pivot(rows, scen, "avg_fct_us", "Avg FCT (us)")
        print_pivot(rows, scen, "p99_fct_us", "P99 FCT (us)")
        print_pivot(rows, scen, "max_fct_us", "Max FCT (us)")
        if scen == "fail5pct":
            print_pivot(rows, scen, "drops", "Packet Drops")

    print(f"\n[6A analyze] wrote sorted graph-ready CSV ({len(rows)} rows): {summary_csv}")

    # Also export compact per-flow FCT table for CDF plotting
    per_flow_csv = out_dir / "per_flow_fcts.csv"
    flow_rows = []
    for j in jobs:
        if not j["csv_path"].exists():
            continue
        with open(j["csv_path"], newline="") as f:
            for row in csv.DictReader(f):
                fin = float(row["finish_time_us"])
                st = float(row["start_time_us"])
                if fin >= 0:
                    flow_rows.append({
                        "scenario": j["scenario"],
                        "ack_ratio": j["ack_ratio"],
                        "algo": j["algo"],
                        "lifespan": j["lifespan"],
                        "seed": j["seed"],
                        "flow_id": int(row["flow_id"]),
                        "fct_us": round(fin - st, 3),
                    })
    flow_rows.sort(key=lambda r: (
        scen_order.get(r["scenario"], 99),
        r["seed"],
        r["ack_ratio"],
        0 if r["algo"] == "oblivious" else 1,
        r["lifespan"],
        r["fct_us"],
    ))
    with open(per_flow_csv, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["scenario", "ack_ratio", "algo", "lifespan", "seed", "flow_id", "fct_us"])
        w.writeheader()
        w.writerows(flow_rows)
    print(f"[6A analyze] wrote per-flow FCT CSV ({len(flow_rows)} rows): {per_flow_csv}")


def main():
    ap = argparse.ArgumentParser(description="[GAP-REPS] Stage 6A: 5x5 Lifespan x ACK Coalescing Grid + OPS")
    ap.add_argument("--scenarios", nargs="+", choices=list(SCENARIOS.keys()), default=list(SCENARIOS.keys()))
    ap.add_argument("--seeds", nargs="+", type=int, default=[42])
    ap.add_argument("--stage", choices=["all", "run", "analyze"], default="all")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--fresh-failures", action="store_true")
    ap.add_argument("--binary", type=Path, default=DEFAULT_BIN)
    ap.add_argument("--out-dir", type=Path, default=REPO / "results" / "eval_6a_lifespan_grid")
    ap.add_argument("--jobs", type=int, default=16)
    ap.add_argument("--timeout", type=int, default=1800)
    args = ap.parse_args()

    out_dir = args.out_dir.resolve()
    binary = args.binary.resolve()
    jobs = build_jobs(binary, out_dir, args.scenarios, args.seeds)

    if args.stage in ("all", "run"):
        if not args.dry_run and not binary.exists():
            sys.exit(f"Binary not found: {binary}")
        stage_run(jobs, out_dir, args.jobs, args.timeout, args.dry_run, args.fresh_failures)

    if args.stage in ("all", "analyze") and not args.dry_run:
        stage_analyze(jobs, out_dir, args.scenarios)


if __name__ == "__main__":
    main()
