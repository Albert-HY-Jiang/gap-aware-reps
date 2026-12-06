#!/usr/bin/env python3
"""
[GAP-REPS] Unified 4-mode evaluation & regression runner for REPS EV Lifespan + Freshness TTL.

Modes (strictly orthogonal via -reps_policy / -reps_ev_lifespan / -reps_ev_ttl_us):
  1. baseline   : lifespan = 1, TTL = 0   (original REPS behavior)
  2. lifespan   : lifespan = L, TTL = 0   (ACK+Reuse EVs, drain-to-zero)
  3. freshness  : lifespan = 1, TTL = T   (timestamp freshness + Option B expired-freeze exit)
  4. combined   : lifespan = L, TTL = T   (both enabled)

Suites (--suite):
  regression : verifies baseline mode matches default (no new flags) and orig binary if present
  freshness  : idle/compute-gap periodic bursts (-connections_mapping) with mid-gap failure,
               mid-gap recovery (Option B), and mid-gap background traffic churn
  lifespan   : ACK coalescing sweep (1:1, 4:1, 8:1, 16:1) across L in {1, 2, 4, 8, 16}
               on 128-host symmetric & asymmetric 8 MiB permutation (paper Fig. 12/13 setup)
  combined   : idle-gap bursts + ACK coalescing (8:1, 16:1) + mid-gap failure & asymmetry
  all        : runs regression + freshness + lifespan + combined

Examples (on CloudLab Ubuntu 22.04 after compiling htsim_uec):
  python3 artifact_scripts/gap_eval_policies.py --dry-run --smoke
  python3 artifact_scripts/gap_eval_policies.py --suite regression
  python3 artifact_scripts/gap_eval_policies.py --smoke --jobs 4
  python3 artifact_scripts/gap_eval_policies.py --suite all --jobs 6
  python3 artifact_scripts/gap_eval_policies.py --stage analyze --out-dir results/policy_eval
"""

import argparse
import csv
import json
import math
import random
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
DEFAULT_BIN = DC / "htsim_uec"
DEFAULT_ORIG_BIN = Path.home() / "reps-baseline-bin" / "htsim_uec_orig"

# Common 2-tier 400G fat-tree simulator flags (matching paper & gap_cold_warm_asym.py)
COMMON_400G_ARGS = [
    "-paths", "65535",
    "-sender_cc_only", "-sender_cc_algo", "mprdma",
    "-linkspeed", "400000",
    "-ecn", "25", "76",
    "-q", "101",
    "-cwnd", "152",
]


# ----------------------------------------------------------------------------------------
# Workload & failure file generators
# ----------------------------------------------------------------------------------------

def make_permutation_pairs(n_nodes, rng_seed):
    """Deterministic derangement (no host sends to itself)."""
    rng = random.Random(rng_seed)
    dsts = list(range(n_nodes))
    while True:
        rng.shuffle(dsts)
        if all(i != d for i, d in enumerate(dsts)):
            return [(i, d) for i, d in enumerate(dsts)]


def write_periodic_burst_cm(
    path,
    n_nodes=32,
    n_rounds=3,
    flow_size_bytes=4_000_000,
    burst_window_us=400,
    gap_us=500,
    perm_seed=101,
    bg_churn=False,
):
    """
    Generate a .cm file with `n_rounds` periodic permutation bursts separated by `gap_us`.
    Same (src, dst) pairs recur across rounds so -connections_mapping carries REPS state
    across the idle gap. `start` values in htsim .cm files are in picoseconds.
    """
    pairs = make_permutation_pairs(n_nodes, perm_seed)
    stride_us = burst_window_us + gap_us
    lines = []
    fid = 1

    for r in range(n_rounds):
        start_ps = r * stride_us * 1_000_000
        for src, dst in pairs:
            lines.append(f"{src}->{dst} id {fid} start {start_ps} size {flow_size_bytes}")
            fid += 1

    if bg_churn:
        # Start heavy shifting background traffic shortly before Round 1 and Round 2
        # using a disjoint permutation so different uplinks become congested during the gap.
        bg_pairs = make_permutation_pairs(n_nodes, perm_seed + 999)[: n_nodes // 2]
        for r in range(1, n_rounds):
            bg_start_us = max(0, r * stride_us - 40)
            bg_start_ps = bg_start_us * 1_000_000
            for src, dst in bg_pairs:
                lines.append(f"{src}->{dst} id {fid} start {bg_start_ps} size {flow_size_bytes * 2}")
                fid += 1

    header = f"Nodes {n_nodes}\nConnections {len(lines)}\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(header + "\n".join(lines) + "\n")
    return path


def write_midgap_cable_fail(path, start_us, max_percent=10):
    """Timed cable failure firing once during the idle gap between Round 0 and Round 1."""
    path.parent.mkdir(parents=True, exist_ok=True)
    content = (
        "Cable-Fail: ON\n"
        f"Cable-Fail-Start-After: {int(start_us * 1_000_000)}\n"
        "Cable-Fail-Period: 1000000000000000000\n"
        f"Cable-Fail-Max-Percent: {max_percent}\n"
    )
    path.write_text(content)
    return path


def write_recover_switch_fail(path, start_us, duration_us):
    """Transient switch failure during Round 0 that recovers mid-gap before Round 1."""
    path.parent.mkdir(parents=True, exist_ok=True)
    content = (
        "Switch-Fail: ON\n"
        f"Switch-Fail-Start-After: {int(start_us * 1_000_000)}\n"
        "Switch-Fail-Period: 1000000000000000000\n"
        "Switch-Fail-Duration: ON\n"
        f"Switch-Fail-Duration-Time: {int(duration_us * 1_000_000)}\n"
        "Switch-Fail-Max-Percent: 1\n"
    )
    path.write_text(content)
    return path


# ----------------------------------------------------------------------------------------
# Policy flag helper (enforces strict 4-mode orthogonality)
# ----------------------------------------------------------------------------------------

def policy_args(mode, lifespan=1, ttl_us=0.0):
    if mode == "default_no_flags":
        return []
    if mode == "baseline":
        return ["-reps_policy", "baseline", "-reps_ev_lifespan", "1", "-reps_ev_ttl_us", "0"]
    if mode == "lifespan":
        return ["-reps_policy", "lifespan", "-reps_ev_lifespan", str(lifespan), "-reps_ev_ttl_us", "0"]
    if mode == "freshness":
        return ["-reps_policy", "freshness", "-reps_ev_lifespan", "1", "-reps_ev_ttl_us", str(ttl_us)]
    if mode == "combined":
        return ["-reps_policy", "combined", "-reps_ev_lifespan", str(lifespan), "-reps_ev_ttl_us", str(ttl_us)]
    raise ValueError(f"Unknown mode: {mode}")


# ----------------------------------------------------------------------------------------
# Job builders for each suite
# ----------------------------------------------------------------------------------------

def build_regression_jobs(binary, orig_binary, out_dir, seed):
    """Phase 5 Step 1: confirm baseline mode is bit-identical to default (and orig if present)."""
    jobs = []
    topo = TOPOS / "fat_tree_128_1os_2t_400g.topo"
    tm = CMS / "test_symm16.cm"
    base_args = [
        "-sack_threshold", "4000", "-end", "90000", "-seed", str(seed),
        "-paths", "65535", "-sender_cc_only", "-sender_cc_algo", "mprdma",
        "-topo", str(topo), "-linkspeed", "400000", "-ecn", "20", "80",
        "-q", "100", "-cwnd", "151", "-load_balancing_algo", "freezing",
        "-tm", str(tm),
    ]
    for case_name, extra in [("reg_sym16", []), ("reg_asym16", ["-failed", "1"])]:
        scen_dir = out_dir / "sim" / "regression" / case_name
        variants = [
            ("default_no_flags", binary, []),
            ("baseline", binary, policy_args("baseline")),
        ]
        if orig_binary and Path(orig_binary).exists():
            variants.append(("orig_binary", Path(orig_binary), []))

        for vname, bin_path, pargs in variants:
            name = f"regression__{case_name}__{vname}"
            csv_path = out_dir / "runs" / f"{name}.csv"
            cmd = [str(bin_path)] + base_args + extra + pargs
            if vname != "orig_binary":
                cmd += ["-reps_stats_csv", str(csv_path)]
            jobs.append({
                "suite": "regression",
                "case": case_name,
                "mode": vname,
                "name": name,
                "cmd": cmd,
                "scen_dir": scen_dir,
                "cwd": scen_dir / name,
                "csv_path": csv_path if vname != "orig_binary" else None,
                "has_failures": False,
                "expected_flow_pkts": None,
            })
    return jobs


def build_freshness_jobs(binary, out_dir, seed, smoke=False):
    """Suite 1: Idle/compute-gap bursts (-connections_mapping) with mid-gap network changes."""
    jobs = []
    topo = TOPOS / "fat_tree_32_1os_2t_400g.topo"
    gen_dir = out_dir / "generated"
    burst_window_us = 400
    gaps = [500] if smoke else [100, 500, 2000]

    for gap_us in gaps:
        ttl_us = max(50, gap_us // 2)  # strictly smaller than gap, comfortably > ~8us RTT
        midgap_us = burst_window_us + gap_us // 2

        # 1a) Mid-gap cable failure (10% cables fail while idle -> cached Round-0 EVs go stale)
        cm_fail = write_periodic_burst_cm(
            gen_dir / f"burst32_gap{gap_us}us.cm",
            n_nodes=32, n_rounds=3, flow_size_bytes=4_000_000,
            burst_window_us=burst_window_us, gap_us=gap_us, bg_churn=False,
        )
        fail_file = write_midgap_cable_fail(
            gen_dir / f"midgap_cable10_gap{gap_us}us.txt",
            start_us=midgap_us, max_percent=10,
        )

        # 1b) Switch fails during Round 0 and recovers mid-gap (exercises Option B expired-freeze exit)
        rec_file = write_recover_switch_fail(
            gen_dir / f"recover_sw_gap{gap_us}us.txt",
            start_us=20, duration_us=(burst_window_us - 20) + gap_us // 2,
        )

        # 1c) Background traffic churn arriving during the gap (no hard link failure)
        cm_churn = write_periodic_burst_cm(
            gen_dir / f"burst32_churn_gap{gap_us}us.cm",
            n_nodes=32, n_rounds=3, flow_size_bytes=4_000_000,
            burst_window_us=burst_window_us, gap_us=gap_us, bg_churn=True,
        )

        subcases = [
            (f"gap{gap_us}us_midfail", cm_fail, fail_file, ["-disable_trim"]),
            (f"gap{gap_us}us_recover", cm_fail, rec_file, ["-disable_trim", "-exit_freeze", str(int(ttl_us * 1_000_000))]),
            (f"gap{gap_us}us_bgchurn", cm_churn, None, ["-disable_trim"]),
        ]
        if smoke:
            subcases = subcases[:2]  # midfail + recover for fast smoke check

        for case_name, cm_path, fpath, extra in subcases:
            scen_dir = out_dir / "sim" / "freshness" / case_name
            modes = [
                ("baseline", policy_args("baseline")),
                ("lifespan_L4", policy_args("lifespan", lifespan=4)),
                (f"freshness_T{ttl_us}", policy_args("freshness", ttl_us=ttl_us)),
                (f"combined_L4_T{ttl_us}", policy_args("combined", lifespan=4, ttl_us=ttl_us)),
            ]
            for mlabel, pargs in modes:
                name = f"freshness__{case_name}__{mlabel}"
                csv_path = out_dir / "runs" / f"{name}.csv"
                cmd = (
                    [str(binary), "-topo", str(topo), "-tm", str(cm_path),
                     "-end", "90000", "-seed", str(seed),
                     "-sack_threshold", "4000",
                     "-load_balancing_algo", "freezing", "-connections_mapping"]
                    + COMMON_400G_ARGS + extra
                    + (["-failures_input", str(fpath), "-other_location"] if fpath else [])
                    + pargs
                    + ["-reps_stats_csv", str(csv_path)]
                )
                jobs.append({
                    "suite": "freshness",
                    "case": case_name,
                    "mode": mlabel,
                    "name": name,
                    "cmd": cmd,
                    "scen_dir": scen_dir,
                    "cwd": scen_dir / name,
                    "csv_path": csv_path,
                    "has_failures": fpath is not None,
                    "expected_flow_pkts": math.ceil(4_000_000 / 4096),
                })
    return jobs


def build_lifespan_jobs(binary, out_dir, seed, smoke=False):
    """Suite 2: ACK coalescing sweep (1:1, 4:1, 8:1, 16:1) across L in {1, 2, 4, 8, 16}."""
    jobs = []
    topo = TOPOS / "fat_tree_128_1os_2t_400g.topo"
    tm = CMS / "perm_n128_s8388608.cm"

    if smoke:
        topos_cfg = [("perm128_asym", ["-failed", "4", "-down_ratio", "0.25"])]
        ratios = [(1, 4000), (16, 64000)]
    else:
        topos_cfg = [
            ("perm128_sym", []),
            ("perm128_asym", ["-failed", "4", "-down_ratio", "0.25"]),
        ]
        ratios = [(1, 4000), (4, 16000), (8, 32000), (16, 64000)]

    for tlabel, extra in topos_cfg:
        for ratio, sack_bytes in ratios:
            case_name = f"{tlabel}_ack{ratio}to1"
            scen_dir = out_dir / "sim" / "lifespan" / case_name
            if smoke:
                l_vals = [16] if ratio == 16 else [4]
            else:
                l_vals = [2, 4, 8, 16]

            modes = [("baseline", policy_args("baseline"))]
            for lv in l_vals:
                modes.append((f"lifespan_L{lv}", policy_args("lifespan", lifespan=lv)))
            # Include freshness & combined at matched L so all 4 modes appear in the table
            matched_l = max(2, ratio)
            modes.append(("freshness_T100", policy_args("freshness", ttl_us=100)))
            modes.append((f"combined_L{matched_l}_T100", policy_args("combined", lifespan=matched_l, ttl_us=100)))

            for mlabel, pargs in modes:
                name = f"lifespan__{case_name}__{mlabel}"
                csv_path = out_dir / "runs" / f"{name}.csv"
                cmd = (
                    [str(binary), "-topo", str(topo), "-tm", str(tm),
                     "-end", "90000", "-seed", str(seed),
                     "-sack_threshold", str(sack_bytes),
                     "-load_balancing_algo", "freezing"]
                    + COMMON_400G_ARGS + extra + pargs
                    + ["-reps_stats_csv", str(csv_path)]
                )
                jobs.append({
                    "suite": "lifespan",
                    "case": case_name,
                    "mode": mlabel,
                    "name": name,
                    "cmd": cmd,
                    "scen_dir": scen_dir,
                    "cwd": scen_dir / name,
                    "csv_path": csv_path,
                    "has_failures": False,
                    "expected_flow_pkts": math.ceil(8_388_608 / 4096),
                })
    return jobs


def build_combined_jobs(binary, out_dir, seed, smoke=False):
    """Suite 3: Idle-gap bursts + ACK coalescing (8:1 / 16:1) + mid-gap failure & asymmetry."""
    jobs = []
    topo = TOPOS / "fat_tree_32_1os_2t_400g.topo"
    gen_dir = out_dir / "generated"
    gap_us = 500
    ttl_us = 200
    burst_window_us = 400

    cm_path = write_periodic_burst_cm(
        gen_dir / f"combined32_gap{gap_us}us.cm",
        n_nodes=32, n_rounds=3, flow_size_bytes=4_000_000,
        burst_window_us=burst_window_us, gap_us=gap_us, bg_churn=False,
    )
    fail_file = write_midgap_cable_fail(
        gen_dir / f"combined_midgap_cable10.txt",
        start_us=burst_window_us + gap_us // 2, max_percent=10,
    )

    ratios = [(16, 64000)] if smoke else [(8, 32000), (16, 64000)]
    for ratio, sack_bytes in ratios:
        case_name = f"gap{gap_us}us_ack{ratio}to1_midfail_asym"
        scen_dir = out_dir / "sim" / "combined" / case_name
        modes = [
            ("baseline", policy_args("baseline")),
            (f"lifespan_L{ratio}", policy_args("lifespan", lifespan=ratio)),
            (f"freshness_T{ttl_us}", policy_args("freshness", ttl_us=ttl_us)),
            (f"combined_L{ratio}_T{ttl_us}", policy_args("combined", lifespan=ratio, ttl_us=ttl_us)),
        ]
        for mlabel, pargs in modes:
            name = f"combined__{case_name}__{mlabel}"
            csv_path = out_dir / "runs" / f"{name}.csv"
            cmd = (
                [str(binary), "-topo", str(topo), "-tm", str(cm_path),
                 "-end", "90000", "-seed", str(seed),
                 "-sack_threshold", str(sack_bytes),
                 "-load_balancing_algo", "freezing", "-connections_mapping",
                 "-disable_trim", "-failed", "2", "-down_ratio", "0.25",
                 "-failures_input", str(fail_file), "-other_location"]
                + COMMON_400G_ARGS + pargs
                + ["-reps_stats_csv", str(csv_path)]
            )
            jobs.append({
                "suite": "combined",
                "case": case_name,
                "mode": mlabel,
                "name": name,
                "cmd": cmd,
                "scen_dir": scen_dir,
                "cwd": scen_dir / name,
                "csv_path": csv_path,
                "has_failures": True,
                "expected_flow_pkts": math.ceil(4_000_000 / 4096),
            })
    return jobs


# ----------------------------------------------------------------------------------------
# Execution & Analysis
# ----------------------------------------------------------------------------------------

def run_one(job, out_dir, timeout_s, dry_run):
    log_path = out_dir / "runs" / f"{job['name']}.log"
    meta_path = out_dir / "runs" / f"{job['name']}.json"
    print("  $ " + " ".join(job["cmd"]))
    if dry_run:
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
        "suite": job["suite"], "case": job["case"], "mode": job["mode"],
        "name": job["name"], "rc": rc, "wall_s": round(dt, 2),
        "cmd": job["cmd"], "cwd": str(job["cwd"]),
        "csv_path": str(job["csv_path"]) if job["csv_path"] else None,
    }
    meta_path.write_text(json.dumps(meta, indent=2))
    return rc, dt


def stage_run(jobs, out_dir, max_jobs, timeout_s, dry_run, fresh_failures):
    (out_dir / "runs").mkdir(parents=True, exist_ok=True)
    print(f"[run] total jobs = {len(jobs)}  max_workers = {max_jobs}")

    for j in jobs:
        if j["has_failures"] and not dry_run:
            cache = j["scen_dir"] / "failures_input" / "saved"
            if fresh_failures and cache.exists():
                shutil.rmtree(cache)
            cache.mkdir(parents=True, exist_ok=True)

    # Phase 1: run one job per failure scenario sequentially so its saved failure
    # placement is cached before the other 3 modes run in parallel.
    phase1, seen = [], set()
    for j in jobs:
        if j["has_failures"] and j["scen_dir"] not in seen:
            seen.add(j["scen_dir"])
            cache = j["scen_dir"] / "failures_input" / "saved"
            if dry_run or not any(cache.glob("saved_*")):
                phase1.append(j)
    phase2 = [j for j in jobs if j not in phase1]

    with ThreadPoolExecutor(max_workers=max(1, max_jobs)) as ex:
        if phase1:
            print(f"[run] priming failure caches ({len(phase1)} runs)")
            futs = [(j, ex.submit(run_one, j, out_dir, timeout_s, dry_run)) for j in phase1]
            for j, f in futs:
                rc, dt = f.result()
                if not dry_run:
                    print(f"  done {j['name']:52s} rc={rc} ({dt:.1f}s)")
        if phase2:
            print(f"[run] executing main batch ({len(phase2)} runs)")
            futs = [(j, ex.submit(run_one, j, out_dir, timeout_s, dry_run)) for j in phase2]
            for j, f in futs:
                rc, dt = f.result()
                if not dry_run:
                    print(f"  done {j['name']:52s} rc={rc} ({dt:.1f}s)")


def percentile(sorted_vals, pct):
    if not sorted_vals:
        return float("nan")
    idx = (len(sorted_vals) - 1) * (pct / 100.0)
    lo = int(math.floor(idx))
    hi = int(math.ceil(idx))
    if lo == hi:
        return sorted_vals[lo]
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (idx - lo)


def parse_run_metrics(job, out_dir):
    log_path = out_dir / "runs" / f"{job['name']}.log"
    if not log_path.exists():
        return None
    text = log_path.read_text(errors="replace")

    # Parse FCTs from stdout ("finished at <fct_us> flowSize ...")
    fcts = [float(m.group(1)) for m in re.finditer(r"finished at ([0-9.]+)\s+flowSize", text)]

    # Packet drops from FAILURE_GENERATOR if present
    drop_match = re.search(r"Total number of dropped packets:\s*(\d+)", text)
    fg_drops = int(drop_match.group(1)) if drop_match else None

    # Parse per-flow REPS CSV if present
    stale_evictions = 0
    reuse_hits = 0
    rand_evs = 0
    freeze_exits = 0
    extra_sends = 0
    unfinished = 0
    csv_fcts = []
    if job["csv_path"] and Path(job["csv_path"]).exists():
        with open(job["csv_path"], newline="") as f:
            for row in csv.DictReader(f):
                stale_evictions += int(row.get("stale_evictions", 0))
                reuse_hits += int(row.get("cache_reuses", 0))
                rand_evs += int(row.get("random_ev_packets", 0))
                freeze_exits += int(row.get("freeze_exits", 0))
                fin = float(row["finish_time_us"])
                st = float(row["start_time_us"])
                if fin < 0:
                    unfinished += 1
                else:
                    csv_fcts.append(fin - st)
                if job.get("expected_flow_pkts"):
                    sent = int(row["packets_sent"])
                    if sent > job["expected_flow_pkts"]:
                        extra_sends += sent - job["expected_flow_pkts"]

    if not fcts and csv_fcts:
        fcts = csv_fcts
    fcts.sort()

    return {
        "suite": job["suite"],
        "case": job["case"],
        "mode": job["mode"],
        "n_flows": len(fcts),
        "unfinished": unfinished,
        "avg_fct_us": sum(fcts) / len(fcts) if fcts else float("nan"),
        "p99_fct_us": percentile(fcts, 99.0),
        "max_fct_us": fcts[-1] if fcts else float("nan"),
        "drops": fg_drops if fg_drops is not None else extra_sends,
        "stale_evictions": stale_evictions,
        "reuse_hits": reuse_hits,
        "rand_evs": rand_evs,
        "freeze_exits": freeze_exits,
        "finish_lines": sorted(l for l in text.splitlines() if "finished at" in l),
    }


def stage_analyze(jobs, out_dir):
    rows = []
    reg_by_case = {}
    for j in jobs:
        m = parse_run_metrics(j, out_dir)
        if m is None:
            continue
        rows.append(m)
        if j["suite"] == "regression":
            reg_by_case.setdefault(j["case"], {})[j["mode"]] = m["finish_lines"]

    # Check regression equivalence explicitly
    if reg_by_case:
        print("\n=== REGRESSION CHECK ===")
        all_ok = True
        for case, modes in reg_by_case.items():
            ref = modes.get("default_no_flags", [])
            for mname, lines in modes.items():
                if mname == "default_no_flags":
                    continue
                same = bool(ref) and (lines == ref)
                all_ok &= same
                print(f"  {case:14s} {mname:18s} identical_to_default={same} ({len(lines)} flows)")
        print("  REGRESSION STATUS:", "PASS" if all_ok else "FAIL")

    # Summary table
    print("\n=== SUMMARY TABLE ===")
    hdr = (
        f"{'Suite':10s} {'Case':30s} {'Mode':20s} {'Flows':>6s} "
        f"{'AvgFCT':>9s} {'P99FCT':>9s} {'MaxFCT':>9s} "
        f"{'Drops':>8s} {'StaleEv':>8s} {'ReuseHit':>10s} {'RandEV':>10s} {'FrzExit':>7s}"
    )
    print(hdr)
    print("-" * len(hdr))
    for r in rows:
        print(
            f"{r['suite']:10s} {r['case']:30s} {r['mode']:20s} {r['n_flows']:6d} "
            f"{r['avg_fct_us']:9.1f} {r['p99_fct_us']:9.1f} {r['max_fct_us']:9.1f} "
            f"{r['drops']:8d} {r['stale_evictions']:8d} {r['reuse_hits']:10d} "
            f"{r['rand_evs']:10d} {r['freeze_exits']:7d}"
        )

    # Save machine-readable summary CSV
    summary_csv = out_dir / "summary.csv"
    summary_csv.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "suite", "case", "mode", "n_flows", "unfinished",
        "avg_fct_us", "p99_fct_us", "max_fct_us", "drops",
        "stale_evictions", "reuse_hits", "rand_evs", "freeze_exits",
    ]
    with open(summary_csv, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for r in rows:
            w.writerow({k: r[k] for k in fields})
    print(f"\n[analyze] wrote {summary_csv}")


def main():
    ap = argparse.ArgumentParser(description="[GAP-REPS] 4-mode policy evaluation runner")
    ap.add_argument("--suite", choices=["all", "regression", "freshness", "lifespan", "combined"], default="all")
    ap.add_argument("--stage", choices=["all", "run", "analyze"], default="all")
    ap.add_argument("--smoke", action="store_true", help="Run fast smoke-test subset for Phase 5 verification")
    ap.add_argument("--dry-run", action="store_true", help="Generate workloads and print commands without running")
    ap.add_argument("--fresh-failures", action="store_true", help="Regenerate cached failure placements")
    ap.add_argument("--binary", type=Path, default=DEFAULT_BIN)
    ap.add_argument("--orig-binary", type=Path, default=DEFAULT_ORIG_BIN)
    ap.add_argument("--out-dir", type=Path, default=None)
    ap.add_argument("--jobs", type=int, default=4)
    ap.add_argument("--timeout", type=int, default=1800)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    out_dir = (args.out_dir or (
        REPO / "results" / ("policy_eval_smoke" if args.smoke else "policy_eval")
    )).resolve()
    binary = args.binary.resolve()
    orig_binary = args.orig_binary.resolve() if args.orig_binary else None

    jobs = []
    if args.suite in ("all", "regression"):
        jobs += build_regression_jobs(binary, orig_binary, out_dir, args.seed)
    if args.suite in ("all", "freshness"):
        jobs += build_freshness_jobs(binary, out_dir, args.seed, smoke=args.smoke)
    if args.suite in ("all", "lifespan"):
        jobs += build_lifespan_jobs(binary, out_dir, args.seed, smoke=args.smoke)
    if args.suite in ("all", "combined"):
        jobs += build_combined_jobs(binary, out_dir, args.seed, smoke=args.smoke)

    if args.stage in ("all", "run"):
        if not args.dry_run and not binary.exists():
            sys.exit(f"Binary not found: {binary}\nBuild first: make -C htsim/sim && make -C htsim/sim/datacenter htsim_uec")
        stage_run(jobs, out_dir, args.jobs, args.timeout, args.dry_run, args.fresh_failures)

    if args.stage in ("all", "analyze") and not args.dry_run:
        stage_analyze(jobs, out_dir)


if __name__ == "__main__":
    main()
