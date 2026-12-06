#!/usr/bin/env python3
"""
[GAP-REPS] Stage 6B: Full 5 x 5 Freshness (TTL / base_rtt) x Unaligned Idle Gap Grid + OPS.

Direct parallel to Stage 6A (Lifespan L x ACK Coalescing Ratio):
  - Topology     : fat_tree_32_1os_2t_400g.topo (32 hosts, 2-tier, 400 Gbps, base_rtt = 8.33 us)
  - Workload     : 2-round periodic 2 MiB inter-ToR permutation (identical src->dst pairs recur after gap)
  - TTL / RTT    : OPS | TTL=inf (Base) | 1x (8.3 us) | 1.6x (13.3 us) | 2x (16.7 us) | 5x (41.7 us) | 25x (208.3 us)
  - Unaligned Gaps (each sits strictly BETWEEN two TTLs):
                   0 us (continuous) | 12 us | 25 us | 100 us | 400 us
  - 3 Scenarios  (pure freshness, L=1, 1:1 ACKs — full 100-entry buffer, parallel to Stage 6A's 3-row grid):
      1. benign_asym  (1:1 ACKs, L=1, -failed 2 -down_ratio 0.25, no hard failure)
                      -> full 100-entry buffer isolates lower-bound mid-flow false-eviction cliff
      2. midgap_fail  (1:1 ACKs, L=1, 1 spine switch fails at gap midpoint, -disable_trim)
                      -> full 100-entry buffer hit by 25% spine outage isolates pure freshness staircase
      3. midgap_rec   (1:1 ACKs, L=1, 1 spine switch fails at t=5us, recovers at gap midpoint,
                       -exit_freeze 150000000) -> tests Option B immediate freeze exit on recovery

  Hygiene fix: failure caches are primed by a disposable pass so `base` (TTL=inf) and all
  `1x..25x` runs load the exact same saved failure file with identical RNG state.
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
DEFAULT_BIN = DC / "htsim_uec"

BASE_RTT_US = 8.33  # 2-tier 400G fat tree (8 hops x 1 us + 4150B serialization)

COMMON_400G_ARGS = [
    "-paths", "65535",
    "-sender_cc_only", "-sender_cc_algo", "mprdma",
    "-linkspeed", "400000",
    "-ecn", "25", "76",
    "-q", "101",
    "-cwnd", "152",
]

GAP_US_LIST = [0, 12, 25, 100, 400]

TTL_SPECS = [
    ("ops",    -1.0, 0.0),
    ("base",    0.0, 0.0),
    ("1x",      1.0, round(1.0 * BASE_RTT_US, 2)),
    ("1.6x",    1.6, round(1.6 * BASE_RTT_US, 2)),
    ("2x",      2.0, round(2.0 * BASE_RTT_US, 2)),
    ("5x",      5.0, round(5.0 * BASE_RTT_US, 2)),
    ("25x",    25.0, round(25.0 * BASE_RTT_US, 2)),
]

SCENARIOS = {
    "benign_asym": {
        "lifespan": 1,
        "sack": 4000,   # 1:1 ACKs -> full 100-entry buffer during active flow
        "r0_end_us": 110,
        "extra": ["-connections_mapping", "-failed", "2", "-down_ratio", "0.25"],
        "fail_mode": None,
    },
    "midgap_fail": {
        "lifespan": 1,
        "sack": 4000,   # 1:1 ACKs -> full 100-entry buffer
        "r0_end_us": 56,
        "extra": ["-connections_mapping", "-disable_trim"],
        "fail_mode": "midgap_switch_fail",
    },
    "midgap_rec": {
        "lifespan": 1,
        "sack": 4000,   # 1:1 ACKs + 150 us freeze timer for Option B recovery test
        "r0_end_us": 110,
        "extra": ["-connections_mapping", "-disable_trim", "-exit_freeze", "150000000"],
        "fail_mode": "midgap_switch_recover",
    },
}


def write_two_round_cm(path: Path, n_nodes: int, r1_start_us: float, size_bytes: int):
    half = n_nodes // 2
    pairs = [(i, (i + half) % n_nodes) for i in range(n_nodes)]
    r1_ps = int(round(r1_start_us * 1_000_000))
    lines = [f"Nodes {n_nodes}", f"Connections {len(pairs) * 2}"]
    fid = 1
    for s, d in pairs:
        lines.append(f"{s}->{d} id {fid} start 0 size {size_bytes}")
        fid += 1
    for s, d in pairs:
        lines.append(f"{s}->{d} id {fid} start {r1_ps} size {size_bytes}")
        fid += 1
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n")


def write_cable_fail(path: Path, start_us: float, duration_us: float = 0.0, max_percent: float = 0.10):
    lines = [
        "Cable-Fail: ON",
        f"Cable-Fail-Start-After: {int(round(start_us * 1_000_000))}",
        "Cable-Fail-Period: 0",
        f"Cable-Fail-Max-Percent: {max_percent}",
    ]
    if duration_us > 0:
        lines += [
            "Cable-Fail-Duration: ON",
            f"Cable-Fail-Duration-Time: {int(round(duration_us * 1_000_000))}",
        ]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n")


def write_switch_fail(path: Path, start_us: float, duration_us: float = 0.0):
    lines = [
        "Switch-Fail: ON",
        f"Switch-Fail-Start-After: {int(round(start_us * 1_000_000))}",
        "Switch-Fail-Period: 1000000000000000000",
        "Switch-Fail-Max-Percent: 1",
    ]
    if duration_us > 0:
        lines += [
            "Switch-Fail-Duration: ON",
            f"Switch-Fail-Duration-Time: {int(round(duration_us * 1_000_000))}",
        ]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n")


def build_jobs(binary, out_dir, scenarios, seeds):
    topo = (TOPOS / "fat_tree_32_1os_2t_400g.topo").resolve()
    gen = out_dir / "generated"
    gen.mkdir(parents=True, exist_ok=True)
    size_bytes = 2_097_152  # 2 MiB
    expected_pkts = math.ceil(size_bytes / 4096)

    jobs = []
    for scen_name in scenarios:
        scfg = SCENARIOS[scen_name]
        lv = scfg["lifespan"]
        sack = scfg["sack"]
        r0_end = scfg["r0_end_us"]

        for gap_us in GAP_US_LIST:
            r1_start = r0_end + gap_us
            cm_path = gen / f"{scen_name}__gap{gap_us}us.cm"
            write_two_round_cm(cm_path, 32, r1_start, size_bytes)

            fpath = None
            if scfg["fail_mode"] == "midgap_switch_fail":
                t_fail = r0_end + (gap_us / 2.0)
                fpath = gen / f"{scen_name}__gap{gap_us}us_swfail.txt"
                write_switch_fail(fpath, start_us=t_fail, duration_us=0.0)
            elif scfg["fail_mode"] == "midgap_cable_fail":
                t_fail = r0_end + (gap_us / 2.0)
                fpath = gen / f"{scen_name}__gap{gap_us}us_cbfail.txt"
                write_cable_fail(fpath, start_us=t_fail, duration_us=0.0, max_percent=0.10)
            elif scfg["fail_mode"] == "midgap_switch_recover":
                t_fail = 5.0
                t_rec = r0_end + (gap_us / 2.0)
                fpath = gen / f"{scen_name}__gap{gap_us}us_swrec.txt"
                write_switch_fail(fpath, start_us=t_fail, duration_us=(t_rec - t_fail))

            scen_gap_dir = out_dir / "sim" / scen_name / f"gap{gap_us}us"

            for seed in seeds:
                for ttl_lbl, ttl_mult, ttl_us in TTL_SPECS:
                    if ttl_lbl == "ops":
                        algo = "oblivious"
                        pargs = []
                        policy_name = "ops"
                    else:
                        algo = "freezing"
                        if ttl_us == 0.0 and lv == 1:
                            policy_name = "baseline"
                            pargs = ["-reps_policy", "baseline", "-reps_ev_lifespan", "1", "-reps_ev_ttl_us", "0"]
                        elif ttl_us == 0.0 and lv > 1:
                            policy_name = "lifespan"
                            pargs = ["-reps_policy", "lifespan", "-reps_ev_lifespan", str(lv), "-reps_ev_ttl_us", "0"]
                        elif ttl_us > 0.0 and lv == 1:
                            policy_name = "freshness"
                            pargs = ["-reps_policy", "freshness", "-reps_ev_lifespan", "1", "-reps_ev_ttl_us", f"{ttl_us:.2f}"]
                        else:
                            policy_name = "combined"
                            pargs = ["-reps_policy", "combined", "-reps_ev_lifespan", str(lv), "-reps_ev_ttl_us", f"{ttl_us:.2f}"]

                    name = f"{scen_name}__gap{gap_us:03d}us__ttl_{ttl_lbl}__s{seed}"
                    csv_path = out_dir / "runs" / f"{name}.csv"
                    cmd = (
                        [str(binary), "-topo", str(topo), "-tm", str(cm_path.resolve()),
                         "-end", "90000", "-seed", str(seed),
                         "-sack_threshold", str(sack),
                         "-load_balancing_algo", algo]
                        + list(scfg["extra"])
                        + (["-failures_input", str(fpath.resolve()), "-other_location"] if fpath else [])
                        + COMMON_400G_ARGS
                        + pargs
                        + ["-reps_stats_csv", str(csv_path)]
                    )
                    jobs.append({
                        "scenario": scen_name,
                        "gap_us": gap_us,
                        "r1_start_us": r1_start,
                        "ttl_label": ttl_lbl,
                        "ttl_mult": ttl_mult,
                        "ttl_us": ttl_us,
                        "lifespan": 0 if algo == "oblivious" else lv,
                        "sack": sack,
                        "algo": "oblivious" if algo == "oblivious" else "reps",
                        "policy": policy_name,
                        "seed": seed,
                        "name": name,
                        "cmd": cmd,
                        "scen_gap_dir": scen_gap_dir,
                        "cwd": scen_gap_dir / name,
                        "csv_path": csv_path,
                        "has_failures": fpath is not None,
                        "expected_flow_pkts": expected_pkts,
                    })
    return jobs


def run_prime(job, timeout_s, dry_run):
    """Disposable priming pass that generates saved_cable/saved_switch once without polluting `base` RNG."""
    prime_cwd = job["scen_gap_dir"] / "_prime"
    # Strip -reps_stats_csv from priming command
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
        "scenario": job["scenario"], "gap_us": job["gap_us"],
        "ttl_label": job["ttl_label"], "ttl_mult": job["ttl_mult"], "ttl_us": job["ttl_us"],
        "lifespan": job["lifespan"], "sack": job["sack"], "seed": job["seed"],
        "rc": rc, "wall_s": round(dt, 2), "cmd": job["cmd"],
    }
    meta_path.write_text(json.dumps(meta, indent=2))
    return rc, dt


def stage_run(jobs, out_dir, max_jobs, timeout_s, dry_run, fresh_failures):
    (out_dir / "runs").mkdir(parents=True, exist_ok=True)
    print(f"[6B run] total jobs = {len(jobs)}  max_workers = {max_jobs}")

    for j in jobs:
        if j["has_failures"] and not dry_run:
            cache = j["scen_gap_dir"] / "failures_input" / "saved"
            if fresh_failures and cache.exists():
                shutil.rmtree(cache)
            cache.mkdir(parents=True, exist_ok=True)

    # Disposable priming pass once per (scenario, gap_us) so ALL measured runs load saved failures identically
    primes, seen = [], set()
    for j in jobs:
        if j["has_failures"] and j["scen_gap_dir"] not in seen and j["ttl_label"] == "base":
            seen.add(j["scen_gap_dir"])
            cache = j["scen_gap_dir"] / "failures_input" / "saved"
            if dry_run or not any(cache.glob("saved_*")):
                primes.append(j)

    t_start = time.time()
    with ThreadPoolExecutor(max_workers=max(1, max_jobs)) as ex:
        if primes:
            print(f"[6B run] priming failure caches ({len(primes)} disposable passes)")
            for j, f in [(j, ex.submit(run_prime, j, timeout_s, dry_run)) for j in primes]:
                rc, dt = f.result()
                if not dry_run:
                    print(f"  prime {j['scenario']}/gap{j['gap_us']}us rc={rc} ({dt:.1f}s)")

        print(f"[6B run] executing all {len(jobs)} measured runs (identical cached failures)")
        done_cnt = 0
        for j, f in [(j, ex.submit(run_one, j, out_dir, timeout_s, dry_run)) for j in jobs]:
            rc, dt = f.result()
            done_cnt += 1
            if not dry_run and (done_cnt % 20 == 0 or done_cnt == len(jobs) or rc != 0):
                print(f"  [{done_cnt:3d}/{len(jobs)}] {j['name']:48s} rc={rc} ({dt:.1f}s)")
    if not dry_run:
        print(f"[6B run] finished all {len(jobs)} runs in {time.time() - t_start:.1f}s")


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

    r0_fcts, r1_fcts = [], []
    r0_stale = r1_stale = 0
    r0_frz_in = r1_frz_in = r0_frz_ex = r1_frz_ex = 0
    reuse_hits = rand_evs = ack_ecn = unfinished = extra_sends = 0
    r1_extra_sends = 0

    if job["csv_path"].exists():
        with open(job["csv_path"], newline="") as f:
            for row in csv.DictReader(f):
                st = float(row["start_time_us"])
                fin = float(row["finish_time_us"])
                is_r1 = st > 1.0
                se = int(row.get("stale_evictions", 0))
                fi = int(row.get("freeze_entries", 0))
                fe = int(row.get("freeze_exits", 0))
                reuse_hits += int(row.get("cache_reuses", 0))
                rand_evs += int(row.get("random_ev_packets", 0))
                ack_ecn += int(row.get("ack_ecn", 0))
                sent = int(row.get("packets_sent", 0))
                over = max(0, sent - job["expected_flow_pkts"])
                extra_sends += over
                if is_r1:
                    r1_stale += se
                    r1_frz_in += fi
                    r1_frz_ex += fe
                    r1_extra_sends += over
                else:
                    r0_stale += se
                    r0_frz_in += fi
                    r0_frz_ex += fe
                if fin < 0:
                    unfinished += 1
                else:
                    (r1_fcts if is_r1 else r0_fcts).append(fin - st)

    r0_fcts.sort()
    r1_fcts.sort()
    all_fcts = sorted(r0_fcts + r1_fcts)
    wall_s = json.loads(meta_path.read_text()).get("wall_s", 0.0) if meta_path.exists() else 0.0

    return {
        "scenario": job["scenario"],
        "gap_us": job["gap_us"],
        "ttl_label": job["ttl_label"],
        "ttl_mult": job["ttl_mult"],
        "ttl_us": job["ttl_us"],
        "algo": job["algo"],
        "policy": job["policy"],
        "lifespan": job["lifespan"],
        "sack": job["sack"],
        "seed": job["seed"],
        "n_flows": len(all_fcts),
        "unfinished": unfinished,
        "r0_avg_fct_us": round(sum(r0_fcts) / len(r0_fcts), 3) if r0_fcts else float("nan"),
        "r0_p99_fct_us": round(percentile(r0_fcts, 99.0), 3),
        "r0_max_fct_us": round(r0_fcts[-1], 3) if r0_fcts else float("nan"),
        "r1_avg_fct_us": round(sum(r1_fcts) / len(r1_fcts), 3) if r1_fcts else float("nan"),
        "r1_median_fct_us": round(percentile(r1_fcts, 50.0), 3),
        "r1_p99_fct_us": round(percentile(r1_fcts, 99.0), 3),
        "r1_max_fct_us": round(r1_fcts[-1], 3) if r1_fcts else float("nan"),
        "all_avg_fct_us": round(sum(all_fcts) / len(all_fcts), 3) if all_fcts else float("nan"),
        "all_p99_fct_us": round(percentile(all_fcts, 99.0), 3),
        "drops": fg_drops if fg_drops is not None else extra_sends,
        "r1_extra_sends": r1_extra_sends,
        "r0_stale_ev": r0_stale,
        "r1_stale_ev": r1_stale,
        "reuse_hits": reuse_hits,
        "rand_evs": rand_evs,
        "ack_ecn": ack_ecn,
        "r1_freeze_entries": r1_frz_in,
        "r1_freeze_exits": r1_frz_ex,
        "wall_s": wall_s,
    }


def print_pivot(rows, scenario, metric, title):
    cols = [t[0] for t in TTL_SPECS]
    lookup = {(r["gap_us"], r["ttl_label"]): r[metric] for r in rows if r["scenario"] == scenario}
    print(f"\n--- {scenario}: {title} ---")
    hdr = f"{'Gap (us)':>9s} " + " ".join(f"{c:>8s}" for c in cols)
    print(hdr)
    print("-" * len(hdr))
    for g in GAP_US_LIST:
        vals = []
        for c in cols:
            v = lookup.get((g, c))
            if v is None:
                vals.append(f"{'--':>8s}")
            elif isinstance(v, int):
                vals.append(f"{v:8d}")
            else:
                vals.append(f"{v:8.1f}")
        print(f"{g:9d} " + " ".join(vals))


def stage_analyze(jobs, out_dir, scenarios):
    scen_order = {s: idx for idx, s in enumerate(SCENARIOS.keys())}
    ttl_order = {t[0]: idx for idx, t in enumerate(TTL_SPECS)}

    rows = [m for j in jobs if (m := parse_job(j, out_dir)) is not None]
    rows.sort(key=lambda r: (
        scen_order.get(r["scenario"], 99),
        r["seed"],
        r["gap_us"],
        ttl_order.get(r["ttl_label"], 99),
    ))

    summary_csv = out_dir / "summary.csv"
    fields = [
        "scenario", "gap_us", "ttl_label", "ttl_mult", "ttl_us", "algo", "policy",
        "lifespan", "sack", "seed", "n_flows", "unfinished",
        "r0_avg_fct_us", "r0_p99_fct_us", "r0_max_fct_us",
        "r1_avg_fct_us", "r1_median_fct_us", "r1_p99_fct_us", "r1_max_fct_us",
        "all_avg_fct_us", "all_p99_fct_us",
        "drops", "r1_extra_sends", "r0_stale_ev", "r1_stale_ev",
        "reuse_hits", "rand_evs", "ack_ecn", "r1_freeze_entries", "r1_freeze_exits", "wall_s",
    ]
    with open(summary_csv, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)

    for scen in scenarios:
        print_pivot(rows, scen, "r1_avg_fct_us", "Round-1 (Post-Gap) Avg FCT (us)")
        print_pivot(rows, scen, "r1_p99_fct_us", "Round-1 (Post-Gap) P99 FCT (us)")
        if scen == "benign_asym":
            print_pivot(rows, scen, "r0_stale_ev", "Round-0 Mid-Flow False Evictions")
        else:
            print_pivot(rows, scen, "drops", "Total Packet Drops")
            print_pivot(rows, scen, "r1_stale_ev", "Round-1 Stale Evictions")
            if scen == "midgap_rec":
                print_pivot(rows, scen, "r1_freeze_exits", "Round-1 Option-B Freeze Exits")

    per_flow_csv = out_dir / "per_flow_fcts.csv"
    flow_rows = []
    for j in jobs:
        if not j["csv_path"].exists():
            continue
        with open(j["csv_path"], newline="") as f:
            for row in csv.DictReader(f):
                st = float(row["start_time_us"])
                fin = float(row["finish_time_us"])
                if fin >= 0:
                    flow_rows.append({
                        "scenario": j["scenario"],
                        "gap_us": j["gap_us"],
                        "ttl_label": j["ttl_label"],
                        "ttl_mult": j["ttl_mult"],
                        "seed": j["seed"],
                        "round": 1 if st > 1.0 else 0,
                        "flow_id": int(row["flow_id"]),
                        "fct_us": round(fin - st, 3),
                    })
    flow_rows.sort(key=lambda r: (
        scen_order.get(r["scenario"], 99), r["seed"], r["gap_us"],
        ttl_order.get(r["ttl_label"], 99), r["round"], r["fct_us"],
    ))
    with open(per_flow_csv, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["scenario", "gap_us", "ttl_label", "ttl_mult", "seed", "round", "flow_id", "fct_us"])
        w.writeheader()
        w.writerows(flow_rows)

    print(f"\n[6B analyze] wrote {summary_csv} ({len(rows)} rows) and {per_flow_csv} ({len(flow_rows)} flow rows)")


def main():
    ap = argparse.ArgumentParser(description="[GAP-REPS] Stage 6B: 5x5 Freshness (TTL/RTT) x Gap Grid + OPS")
    ap.add_argument("--scenarios", nargs="+", choices=list(SCENARIOS.keys()), default=list(SCENARIOS.keys()))
    ap.add_argument("--seeds", nargs="+", type=int, default=[42])
    ap.add_argument("--stage", choices=["all", "run", "analyze"], default="all")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--fresh-failures", action="store_true")
    ap.add_argument("--binary", type=Path, default=DEFAULT_BIN)
    ap.add_argument("--out-dir", type=Path, default=REPO / "results" / "eval_6b_ttl_grid")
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
