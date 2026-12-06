#!/usr/bin/env python3
"""
[GAP-REPS] Stage 6C: Combined (Lifespan + Freshness) Showcase & Paper-Aligned Workloads.

Uses empirically chosen parameters from Stage 6A & Stage 6B:
  - Freshness TTL : 5 x base_rtt (41.65 us on 2-tier 400G, 62.50 us on 3-tier 400G)
  - Lifespan L    : L=2 & L=4 at 4:1 coalescing (paper steady-state workloads);
                    L=4 & L=16 at 16:1 coalescing (gap-aware periodic combined showcase).

Groups & Cases (13 cases x 8 policies = 104 runs, ~25-45 s on 32-core CloudLab at --jobs 16):
  1. flow_size (128-host 2-tier, asym -failed 4, 4:1 coalescing + 1:1 baseline ref):
       - perm128_512k (512 KB), perm128_4m (4 MiB), perm128_8m (8 MiB), perm128_16m (16 MiB)
  2. pattern (128-host asym 4:1 4 MiB + 32-host batched All-to-All):
       - pat_tornado_4m, pat_incast32_4m, pat_alltoall32_512k
  3. topology (128-host 4 MiB perm, asym 50% ToR-0 uplinks degraded, 4:1):
       - topo_ft128_3t_1os (3-tier 1:1, base_rtt=12.5us -> TTL=62.5us, BDP-scaled q/ecn/cwnd)
       - topo_ft128_2t_4os (2-tier 4:1 oversubscribed, -failed 1)
  4. combined_gap (32-host 2-tier, asym + mid-gap cable fail + 16:1 coalescing, 3 rounds):
       - gap32_perm_512k, gap32_perm_2m, gap32_perm_8m, gap32_ring_ar_2m (inter-ToR Ring AllReduce)

Hygiene: failure caches use a disposable `_prime` pass so every policy loads identical saved
failures with exact RNG parity. Saves to dedicated results/eval_6c_workloads/.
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

TTL_MULT = 5.0  # Empirically chosen from Stage 6B (0 false evictions, catches all gaps >= 50 us)

ARGS_2T_400G = [
    "-paths", "65535",
    "-sender_cc_only", "-sender_cc_algo", "mprdma",
    "-linkspeed", "400000",
    "-ecn", "25", "76",
    "-q", "101",
    "-cwnd", "152",
]

# 3-tier 400G BDP-scaled parameters (6 hops one-way = 12 us prop + ~0.5 us ser -> 1.5x 2-tier BDP)
ARGS_3T_400G = [
    "-paths", "65535",
    "-sender_cc_only", "-sender_cc_algo", "mprdma",
    "-linkspeed", "400000",
    "-ecn", "37", "113",
    "-q", "151",
    "-cwnd", "227",
]


def make_policies(ack_ratio: int, sack_bytes: int, ttl_us: float, l_low: int, l_high: int):
    """8 uniform policy slots per case: baseline_1to1 ref, ops, baseline, L_low, L_high, T5x, comb_low, comb_high."""
    t_str = f"{ttl_us:.2f}"
    return [
        ("baseline_1to1",   "freezing",  4000,       1,      0.0, ["-reps_policy", "baseline",  "-reps_ev_lifespan", "1",           "-reps_ev_ttl_us", "0"]),
        ("ops",             "oblivious", sack_bytes, 0,      0.0, []),
        ("baseline",        "freezing",  sack_bytes, 1,      0.0, ["-reps_policy", "baseline",  "-reps_ev_lifespan", "1",           "-reps_ev_ttl_us", "0"]),
        (f"lifespan_L{l_low}",  "freezing", sack_bytes, l_low,  0.0, ["-reps_policy", "lifespan",  "-reps_ev_lifespan", str(l_low),  "-reps_ev_ttl_us", "0"]),
        (f"lifespan_L{l_high}", "freezing", sack_bytes, l_high, 0.0, ["-reps_policy", "lifespan",  "-reps_ev_lifespan", str(l_high), "-reps_ev_ttl_us", "0"]),
        ("freshness_5x",    "freezing",  sack_bytes, 1,   ttl_us, ["-reps_policy", "freshness", "-reps_ev_lifespan", "1",           "-reps_ev_ttl_us", t_str]),
        (f"combined_L{l_low}_5x",  "freezing", sack_bytes, l_low,  ttl_us, ["-reps_policy", "combined", "-reps_ev_lifespan", str(l_low),  "-reps_ev_ttl_us", t_str]),
        (f"combined_L{l_high}_5x", "freezing", sack_bytes, l_high, ttl_us, ["-reps_policy", "combined", "-reps_ev_lifespan", str(l_high), "-reps_ev_ttl_us", t_str]),
    ]


def write_perm_cm(path: Path, n_nodes: int, size_bytes: int, seed: int = 101):
    rng = random.Random(seed)
    dsts = list(range(n_nodes))
    while True:
        rng.shuffle(dsts)
        if all(i != dsts[i] for i in range(n_nodes)):
            break
    lines = [f"Nodes {n_nodes}", f"Connections {n_nodes}"]
    for i in range(n_nodes):
        lines.append(f"{i}->{dsts[i]} id {i + 1} start 0 size {size_bytes}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n")


def write_alltoall_cm(path: Path, n_nodes: int, size_bytes: int, concurrent: int = 4, seed: int = 101):
    """Batched All-to-All matching REPS paper's alltoall4 structure (n_nodes * (n_nodes - 1) flows)."""
    rng = random.Random(seed)
    conns = []
    trig_lines = []
    fid = 1
    tid = 1
    for s in range(n_nodes):
        dsts = [d for d in range(n_nodes) if d != s]
        rng.shuffle(dsts)
        prev_tid = None
        for b_start in range(0, len(dsts), concurrent):
            batch = dsts[b_start:b_start + concurrent]
            next_tid = tid if (b_start + concurrent < len(dsts)) else None
            if next_tid is not None:
                trig_lines.append(f"trigger id {next_tid} multishot {len(batch)}")
                tid += 1
            for d in batch:
                start_str = "start 0" if prev_tid is None else f"trigger {prev_tid}"
                done_str = f" send_done_trigger {next_tid}" if next_tid is not None else ""
                conns.append(f"{s}->{d} id {fid} {start_str} size {size_bytes}{done_str}")
                fid += 1
            prev_tid = next_tid
    header = [f"Nodes {n_nodes}", f"Connections {len(conns)}", f"Triggers {len(trig_lines)}"]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(header + conns + trig_lines) + "\n")


def write_periodic_perm_cm(path: Path, n_nodes: int, rounds: int, round_period_us: int, size_bytes: int):
    half = n_nodes // 2
    pairs = [(i, (i + half) % n_nodes) for i in range(n_nodes)]
    lines = [f"Nodes {n_nodes}", f"Connections {len(pairs) * rounds}"]
    fid = 1
    for r in range(rounds):
        start_ps = r * round_period_us * 1_000_000
        for s, d in pairs:
            lines.append(f"{s}->{d} id {fid} start {start_ps} size {size_bytes}")
            fid += 1
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n")


def write_periodic_ring_ar_cm(path: Path, n_nodes: int, tor_radix: int, rounds: int, round_period_us: int, size_bytes: int):
    """Inter-ToR Ring AllReduce where every ring hop crosses ToR uplinks and spine switches."""
    n_tors = n_nodes // tor_radix
    ring = [t * tor_radix + h for h in range(tor_radix) for t in range(n_tors)]
    pairs = [(ring[i], ring[(i + 1) % n_nodes]) for i in range(n_nodes)]
    lines = [f"Nodes {n_nodes}", f"Connections {len(pairs) * rounds}"]
    fid = 1
    for r in range(rounds):
        start_ps = r * round_period_us * 1_000_000
        for s, d in pairs:
            lines.append(f"{s}->{d} id {fid} start {start_ps} size {size_bytes}")
            fid += 1
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n")


def write_cable_fail(path: Path, start_us: float, max_percent: float = 0.10):
    lines = [
        "Cable-Fail: ON",
        f"Cable-Fail-Start-After: {int(round(start_us * 1_000_000))}",
        "Cable-Fail-Period: 0",
        f"Cable-Fail-Max-Percent: {max_percent}",
    ]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n")


def build_cases(out_dir: Path):
    gen = out_dir / "generated"
    gen.mkdir(parents=True, exist_ok=True)

    cm_perm128_512k = gen / "perm128_512k.cm"
    write_perm_cm(cm_perm128_512k, 128, 524_288, seed=101)

    cm_a2a32_512k = gen / "alltoall32_512k.cm"
    write_alltoall_cm(cm_a2a32_512k, 32, 524_288, concurrent=4, seed=101)

    cm_gap_512k = gen / "gap32_perm_512k.cm"
    cm_gap_2m = gen / "gap32_perm_2m.cm"
    cm_gap_8m = gen / "gap32_perm_8m.cm"
    cm_ring_2m = gen / "gap32_ring_ar_2m.cm"
    write_periodic_perm_cm(cm_gap_512k, 32, rounds=3, round_period_us=600, size_bytes=524_288)
    write_periodic_perm_cm(cm_gap_2m,   32, rounds=3, round_period_us=700, size_bytes=2_097_152)
    write_periodic_perm_cm(cm_gap_8m,   32, rounds=3, round_period_us=1200, size_bytes=8_388_608)
    write_periodic_ring_ar_cm(cm_ring_2m, 32, tor_radix=4, rounds=3, round_period_us=700, size_bytes=2_097_152)

    # Mid-gap persistent cable failure (10% of cables = ~3 uplinks) in Round 0->1 compute gap
    fail_300 = gen / "midgap_cb_300us.txt"
    fail_400 = gen / "midgap_cb_400us.txt"
    fail_700 = gen / "midgap_cb_700us.txt"
    write_cable_fail(fail_300, start_us=300, max_percent=0.10)
    write_cable_fail(fail_400, start_us=400, max_percent=0.10)
    write_cable_fail(fail_700, start_us=700, max_percent=0.10)

    t128_2t = TOPOS / "fat_tree_128_1os_2t_400g.topo"
    t128_3t = TOPOS / "fat_tree_128_1os_3t_400g.topo"
    t128_4os = TOPOS / "fat_tree_128_4os_2t_400g.topo"
    t32_2t = TOPOS / "fat_tree_32_1os_2t_400g.topo"

    return [
        # --- Group 1: Paper Flow Size Sweep (128-host 2-tier, asym, 4:1 coalescing) ---
        {
            "group": "flow_size", "case": "perm128_512k", "topo_name": "ft128_2t_1os",
            "pattern": "perm", "flow_size_kb": 512, "ack_ratio": 4, "sack": 16000,
            "base_rtt_us": 8.33, "l_low": 2, "l_high": 4, "net_args": ARGS_2T_400G,
            "topo": t128_2t, "tm": cm_perm128_512k, "fail": None,
            "extra": ["-failed", "4", "-down_ratio", "0.25"],
        },
        {
            "group": "flow_size", "case": "perm128_4m", "topo_name": "ft128_2t_1os",
            "pattern": "perm", "flow_size_kb": 4096, "ack_ratio": 4, "sack": 16000,
            "base_rtt_us": 8.33, "l_low": 2, "l_high": 4, "net_args": ARGS_2T_400G,
            "topo": t128_2t, "tm": CMS / "perm_n128_s4194304.cm", "fail": None,
            "extra": ["-failed", "4", "-down_ratio", "0.25"],
        },
        {
            "group": "flow_size", "case": "perm128_8m", "topo_name": "ft128_2t_1os",
            "pattern": "perm", "flow_size_kb": 8192, "ack_ratio": 4, "sack": 16000,
            "base_rtt_us": 8.33, "l_low": 2, "l_high": 4, "net_args": ARGS_2T_400G,
            "topo": t128_2t, "tm": CMS / "perm_n128_s8388608.cm", "fail": None,
            "extra": ["-failed", "4", "-down_ratio", "0.25"],
        },
        {
            "group": "flow_size", "case": "perm128_16m", "topo_name": "ft128_2t_1os",
            "pattern": "perm", "flow_size_kb": 16384, "ack_ratio": 4, "sack": 16000,
            "base_rtt_us": 8.33, "l_low": 2, "l_high": 4, "net_args": ARGS_2T_400G,
            "topo": t128_2t, "tm": CMS / "perm_n128_s16777216.cm", "fail": None,
            "extra": ["-failed", "4", "-down_ratio", "0.25"],
        },

        # --- Group 2: Paper Traffic Patterns (asym, 4:1 coalescing) ---
        {
            "group": "pattern", "case": "pat_tornado_4m", "topo_name": "ft128_2t_1os",
            "pattern": "tornado", "flow_size_kb": 4096, "ack_ratio": 4, "sack": 16000,
            "base_rtt_us": 8.33, "l_low": 2, "l_high": 4, "net_args": ARGS_2T_400G,
            "topo": t128_2t, "tm": CMS / "tornado_n128_s4194304.cm", "fail": None,
            "extra": ["-failed", "4", "-down_ratio", "0.25"],
        },
        {
            "group": "pattern", "case": "pat_incast32_4m", "topo_name": "ft128_2t_1os",
            "pattern": "incast32", "flow_size_kb": 4096, "ack_ratio": 4, "sack": 16000,
            "base_rtt_us": 8.33, "l_low": 2, "l_high": 4, "net_args": ARGS_2T_400G,
            "topo": t128_2t, "tm": CMS / "incast_n128_s4194304_d32.cm", "fail": None,
            "extra": ["-failed", "4", "-down_ratio", "0.25"],
        },
        {
            "group": "pattern", "case": "pat_alltoall32_512k", "topo_name": "ft32_2t_1os",
            "pattern": "alltoall", "flow_size_kb": 512, "ack_ratio": 4, "sack": 16000,
            "base_rtt_us": 8.33, "l_low": 2, "l_high": 4, "net_args": ARGS_2T_400G,
            "topo": t32_2t, "tm": cm_a2a32_512k, "fail": None,
            "extra": ["-connections_mapping", "-failed", "2", "-down_ratio", "0.25"],
        },

        # --- Group 3: Topologies (4 MiB perm, asym 50% ToR-0 uplinks degraded, 4:1) ---
        {
            "group": "topology", "case": "topo_ft128_3t_1os", "topo_name": "ft128_3t_1os",
            "pattern": "perm", "flow_size_kb": 4096, "ack_ratio": 4, "sack": 16000,
            "base_rtt_us": 12.50, "l_low": 2, "l_high": 4, "net_args": ARGS_3T_400G,
            "topo": t128_3t, "tm": CMS / "perm_n128_s4194304.cm", "fail": None,
            "extra": ["-failed", "2", "-down_ratio", "0.25"],
        },
        {
            "group": "topology", "case": "topo_ft128_2t_4os", "topo_name": "ft128_2t_4os",
            "pattern": "perm", "flow_size_kb": 4096, "ack_ratio": 4, "sack": 16000,
            "base_rtt_us": 8.33, "l_low": 2, "l_high": 4, "net_args": ARGS_2T_400G,
            "topo": t128_4os, "tm": CMS / "perm_n128_s4194304.cm", "fail": None,
            "extra": ["-failed", "1", "-down_ratio", "0.25"],
        },

        # --- Group 4: Combined Showcase (Periodic Gaps + 16:1 Coalescing + Asym + Mid-Gap Failure) ---
        {
            "group": "combined_gap", "case": "gap32_perm_512k", "topo_name": "ft32_2t_1os",
            "pattern": "periodic_perm", "flow_size_kb": 512, "ack_ratio": 16, "sack": 64000,
            "base_rtt_us": 8.33, "l_low": 4, "l_high": 16, "net_args": ARGS_2T_400G,
            "topo": t32_2t, "tm": cm_gap_512k, "fail": fail_300,
            "extra": ["-connections_mapping", "-disable_trim", "-failed", "2", "-down_ratio", "0.25"],
        },
        {
            "group": "combined_gap", "case": "gap32_perm_2m", "topo_name": "ft32_2t_1os",
            "pattern": "periodic_perm", "flow_size_kb": 2048, "ack_ratio": 16, "sack": 64000,
            "base_rtt_us": 8.33, "l_low": 4, "l_high": 16, "net_args": ARGS_2T_400G,
            "topo": t32_2t, "tm": cm_gap_2m, "fail": fail_400,
            "extra": ["-connections_mapping", "-disable_trim", "-failed", "2", "-down_ratio", "0.25"],
        },
        {
            "group": "combined_gap", "case": "gap32_perm_8m", "topo_name": "ft32_2t_1os",
            "pattern": "periodic_perm", "flow_size_kb": 8192, "ack_ratio": 16, "sack": 64000,
            "base_rtt_us": 8.33, "l_low": 4, "l_high": 16, "net_args": ARGS_2T_400G,
            "topo": t32_2t, "tm": cm_gap_8m, "fail": fail_700,
            "extra": ["-connections_mapping", "-disable_trim", "-failed", "2", "-down_ratio", "0.25"],
        },
        {
            "group": "combined_gap", "case": "gap32_ring_ar_2m", "topo_name": "ft32_2t_1os",
            "pattern": "ring_allreduce", "flow_size_kb": 2048, "ack_ratio": 16, "sack": 64000,
            "base_rtt_us": 8.33, "l_low": 4, "l_high": 16, "net_args": ARGS_2T_400G,
            "topo": t32_2t, "tm": cm_ring_2m, "fail": fail_400,
            "extra": ["-connections_mapping", "-disable_trim", "-failed", "2", "-down_ratio", "0.25"],
        },
    ]


def build_jobs(binary, out_dir, groups, seeds):
    cases = [c for c in build_cases(out_dir) if c["group"] in groups]
    jobs = []
    for c in cases:
        topo = c["topo"].resolve()
        tm = c["tm"].resolve()
        fpath = c["fail"].resolve() if c["fail"] else None
        for p in (topo, tm):
            if not p.exists():
                sys.exit(f"Missing input file: {p}")
        case_dir = out_dir / "sim" / c["group"] / c["case"]
        expected_pkts = math.ceil((c["flow_size_kb"] * 1024) / 4096)
        ttl_us = round(TTL_MULT * c["base_rtt_us"], 2)
        policies = make_policies(c["ack_ratio"], c["sack"], ttl_us, c["l_low"], c["l_high"])

        for seed in seeds:
            for p_idx, (pname, algo, sack_b, lv, p_ttl, pargs) in enumerate(policies):
                name = f"{c['group']}__{c['case']}__{pname}__s{seed}"
                csv_path = out_dir / "runs" / f"{name}.csv"
                cmd = (
                    [str(binary), "-topo", str(topo), "-tm", str(tm),
                     "-end", "90000", "-seed", str(seed),
                     "-sack_threshold", str(sack_b),
                     "-load_balancing_algo", algo]
                    + list(c["extra"])
                    + (["-failures_input", str(fpath), "-other_location"] if fpath else [])
                    + list(c["net_args"])
                    + pargs
                    + ["-reps_stats_csv", str(csv_path)]
                )
                jobs.append({
                    "group": c["group"],
                    "case": c["case"],
                    "topo_name": c["topo_name"],
                    "pattern": c["pattern"],
                    "flow_size_kb": c["flow_size_kb"],
                    "ack_ratio": 1 if pname == "baseline_1to1" else c["ack_ratio"],
                    "policy": pname,
                    "policy_idx": p_idx,
                    "algo": "oblivious" if algo == "oblivious" else "reps",
                    "lifespan": lv,
                    "ttl_us": p_ttl,
                    "seed": seed,
                    "name": name,
                    "cmd": cmd,
                    "case_dir": case_dir,
                    "cwd": case_dir / name,
                    "csv_path": csv_path,
                    "has_failures": fpath is not None,
                    "expected_flow_pkts": expected_pkts,
                })
    return jobs


def run_prime(job, timeout_s, dry_run):
    prime_cwd = job["case_dir"] / "_prime"
    cmd = list(job["cmd"])
    if "-reps_stats_csv" in cmd:
        idx = cmd.index("-reps_stats_csv")
        cmd = cmd[:idx] + cmd[idx + 2:]
    if dry_run:
        print("  [prime] $ " + " ".join(cmd))
        return 0, 0.0
    prime_cwd.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    with open(prime_cwd / "prime.log", "w") as log:
        rc = subprocess.run(cmd, cwd=prime_cwd, stdout=log, stderr=subprocess.STDOUT, timeout=timeout_s).returncode
    return rc, time.time() - t0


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
        "group": job["group"], "case": job["case"], "policy": job["policy"],
        "seed": job["seed"], "rc": rc, "wall_s": round(dt, 2), "cmd": job["cmd"],
    }
    meta_path.write_text(json.dumps(meta, indent=2))
    return rc, dt


def stage_run(jobs, out_dir, max_jobs, timeout_s, dry_run, fresh_failures):
    (out_dir / "runs").mkdir(parents=True, exist_ok=True)
    print(f"[6C run] total jobs = {len(jobs)}  max_workers = {max_jobs}")

    for j in jobs:
        if j["has_failures"] and not dry_run:
            cache = j["case_dir"] / "failures_input" / "saved"
            if fresh_failures and cache.exists():
                shutil.rmtree(cache)
            cache.mkdir(parents=True, exist_ok=True)

    # Disposable priming pass once per failure case for exact RNG parity across all policies
    primes, seen = [], set()
    for j in jobs:
        if j["has_failures"] and j["case_dir"] not in seen and j["policy"] == "baseline":
            seen.add(j["case_dir"])
            cache = j["case_dir"] / "failures_input" / "saved"
            if dry_run or not any(cache.glob("saved_*")):
                primes.append(j)

    t_start = time.time()
    with ThreadPoolExecutor(max_workers=max(1, max_jobs)) as ex:
        if primes:
            print(f"[6C run] priming failure caches ({len(primes)} disposable passes)")
            for j, f in [(j, ex.submit(run_prime, j, timeout_s, dry_run)) for j in primes]:
                rc, dt = f.result()
                if not dry_run:
                    print(f"  prime {j['case']:24s} rc={rc} ({dt:.1f}s)")

        print(f"[6C run] executing all {len(jobs)} measured runs")
        done_cnt = 0
        for j, f in [(j, ex.submit(run_one, j, out_dir, timeout_s, dry_run)) for j in jobs]:
            rc, dt = f.result()
            done_cnt += 1
            if not dry_run and (done_cnt % 12 == 0 or done_cnt == len(jobs) or rc != 0):
                print(f"  [{done_cnt:3d}/{len(jobs)}] {j['name']:52s} rc={rc} ({dt:.1f}s)")
    if not dry_run:
        print(f"[6C run] finished all {len(jobs)} runs in {time.time() - t_start:.1f}s")


def percentile(sorted_vals, pct):
    if not sorted_vals:
        return float("nan")
    idx = (len(sorted_vals) - 1) * (pct / 100.0)
    lo, hi = int(math.floor(idx)), int(math.ceil(idx))
    return sorted_vals[lo] if lo == hi else sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (idx - lo)


def parse_job(job, out_dir):
    log_path = out_dir / "runs" / f"{job['name']}.log"
    meta_path = out_dir / "runs" / f"{job['name']}.json"
    if not log_path.exists():
        return None

    text = log_path.read_text(errors="replace")
    drop_match = re.search(r"Total number of dropped packets:\s*(\d+)", text)
    fg_drops = int(drop_match.group(1)) if drop_match else None

    fcts = []
    stale_ev = reuse_hits = rand_evs = ack_ecn = freeze_entries = freeze_exits = 0
    extra_sends = unfinished = 0
    if job["csv_path"].exists():
        with open(job["csv_path"], newline="") as f:
            for row in csv.DictReader(f):
                stale_ev += int(row.get("stale_evictions", 0))
                reuse_hits += int(row.get("cache_reuses", 0))
                rand_evs += int(row.get("random_ev_packets", 0))
                ack_ecn += int(row.get("ack_ecn", 0))
                freeze_entries += int(row.get("freeze_entries", 0))
                freeze_exits += int(row.get("freeze_exits", 0))
                fin = float(row["finish_time_us"])
                st = float(row["start_time_us"])
                if fin < 0:
                    unfinished += 1
                else:
                    fcts.append(fin - st)
                sent = int(row.get("packets_sent", 0))
                if sent > job["expected_flow_pkts"]:
                    extra_sends += sent - job["expected_flow_pkts"]
    fcts.sort()

    wall_s = json.loads(meta_path.read_text()).get("wall_s", 0.0) if meta_path.exists() else 0.0
    return {
        "group": job["group"],
        "case": job["case"],
        "topo_name": job["topo_name"],
        "pattern": job["pattern"],
        "flow_size_kb": job["flow_size_kb"],
        "ack_ratio": job["ack_ratio"],
        "policy": job["policy"],
        "policy_idx": job["policy_idx"],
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
        "stale_evictions": stale_ev,
        "reuse_hits": reuse_hits,
        "rand_evs": rand_evs,
        "ack_ecn": ack_ecn,
        "freeze_entries": freeze_entries,
        "freeze_exits": freeze_exits,
        "wall_s": wall_s,
    }


def stage_analyze(jobs, out_dir):
    group_order = {"flow_size": 0, "pattern": 1, "topology": 2, "combined_gap": 3}
    case_order = {j["case"]: idx for idx, j in enumerate(jobs)}  # preserves declaration order

    rows = [m for j in jobs if (m := parse_job(j, out_dir)) is not None]
    rows.sort(key=lambda r: (
        group_order.get(r["group"], 99),
        case_order.get(r["case"], 999),
        r["seed"],
        r["policy_idx"],
    ))

    summary_csv = out_dir / "summary.csv"
    fields = [
        "group", "case", "topo_name", "pattern", "flow_size_kb", "ack_ratio",
        "policy", "algo", "lifespan", "ttl_us", "seed",
        "n_flows", "unfinished", "avg_fct_us", "median_fct_us", "p95_fct_us",
        "p99_fct_us", "max_fct_us", "drops", "stale_evictions", "reuse_hits",
        "rand_evs", "ack_ecn", "freeze_entries", "freeze_exits", "wall_s",
    ]
    with open(summary_csv, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)

    print("\n=== STAGE 6C SUMMARY ===")
    hdr = f"{'Group':12s} {'Case':19s} {'Policy':17s} {'Fin':>4s} {'Unf':>3s} {'Avg':>8s} {'P99':>8s} {'Max':>8s} {'Drops':>7s} {'StaleEv':>7s}"
    print(hdr)
    print("-" * len(hdr))
    last_case = None
    for r in rows:
        if last_case is not None and r["case"] != last_case:
            print("-" * len(hdr))
        last_case = r["case"]
        print(
            f"{r['group']:12s} {r['case']:19s} {r['policy']:17s} "
            f"{r['n_flows']:4d} {r['unfinished']:3d} {r['avg_fct_us']:8.1f} "
            f"{r['p99_fct_us']:8.1f} {r['max_fct_us']:8.1f} {r['drops']:7d} {r['stale_evictions']:7d}"
        )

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
                        "group": j["group"], "case": j["case"], "policy": j["policy"],
                        "policy_idx": j["policy_idx"], "seed": j["seed"],
                        "flow_id": int(row["flow_id"]), "start_time_us": round(st, 3),
                        "fct_us": round(fin - st, 3),
                    })
    flow_rows.sort(key=lambda r: (
        group_order.get(r["group"], 99), case_order.get(r["case"], 999),
        r["seed"], r["policy_idx"], r["fct_us"],
    ))
    with open(per_flow_csv, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["group", "case", "policy", "seed", "flow_id", "start_time_us", "fct_us"], extrasaction="ignore")
        w.writeheader()
        w.writerows(flow_rows)

    print(f"\n[6C analyze] wrote {summary_csv} ({len(rows)} rows) and {per_flow_csv} ({len(flow_rows)} flow rows)")


def main():
    ap = argparse.ArgumentParser(description="[GAP-REPS] Stage 6C: Combined Showcase & Paper Workloads")
    ap.add_argument("--groups", nargs="+", choices=["flow_size", "pattern", "topology", "combined_gap"],
                    default=["flow_size", "pattern", "topology", "combined_gap"])
    ap.add_argument("--seeds", nargs="+", type=int, default=[42])
    ap.add_argument("--stage", choices=["all", "run", "analyze"], default="all")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--fresh-failures", action="store_true")
    ap.add_argument("--binary", type=Path, default=DEFAULT_BIN)
    ap.add_argument("--out-dir", type=Path, default=REPO / "results" / "eval_6c_workloads")
    ap.add_argument("--jobs", type=int, default=16)
    ap.add_argument("--timeout", type=int, default=1800)
    args = ap.parse_args()

    out_dir = args.out_dir.resolve()
    binary = args.binary.resolve()
    jobs = build_jobs(binary, out_dir, args.groups, args.seeds)

    if args.stage in ("all", "run"):
        if not args.dry_run and not binary.exists():
            sys.exit(f"Binary not found: {binary}")
        stage_run(jobs, out_dir, args.jobs, args.timeout, args.dry_run, args.fresh_failures)

    if args.stage in ("all", "analyze") and not args.dry_run:
        stage_analyze(jobs, out_dir)


if __name__ == "__main__":
    main()
