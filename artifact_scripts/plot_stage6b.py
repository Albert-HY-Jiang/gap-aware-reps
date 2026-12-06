#!/usr/bin/env python3
"""
[GAP-REPS] Stage 6B Visualization: 5x5 Pure Freshness (TTL/RTT) x Unaligned Idle Gap Grid + OPS.

Reads results/eval_6b_ttl_grid_v2/summary.csv and per_flow_fcts.csv and produces:
  1. fig_6b_heatmaps.png : 3x3 annotated heatmap matrix (benign_asym / midgap_fail / midgap_rec
                           x Round-1 Avg FCT, Round-1 P99 FCT, Round-1 Stale Evictions)
  2. fig_6b_cdf_key.png  : 3x3 Round-1 (post-gap) FCT CDF comparison at 12, 100, and 400 us gaps.
"""

import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

REPO = Path(__file__).resolve().parent.parent
OUT_DIR = REPO / "results" / "eval_6b_ttl_grid_v2"
CSV_PATH = OUT_DIR / "summary.csv"
FLOW_CSV_PATH = OUT_DIR / "per_flow_fcts.csv"

SCENARIOS = [
    ("benign_asym", "Benign Gap (Asym, No Failure)"),
    ("midgap_fail", "Mid-Gap Spine Switch Failure"),
    ("midgap_rec",  "Mid-Gap Spine Switch Recovery"),
]
GAPS = [0, 12, 25, 100, 400]
TTL_COLS = [
    ("ops",  "OPS"),
    ("base", "TTL=∞\n(Base)"),
    ("1x",   "1×RTT\n(8.3µs)"),
    ("1.6x", "1.6×\n(13.3µs)"),
    ("2x",   "2×RTT\n(16.7µs)"),
    ("5x",   "5×RTT\n(41.7µs)"),
    ("25x",  "25×RTT\n(208µs)"),
]


def load_summary():
    data = {}
    with open(CSV_PATH, newline="") as f:
        for row in csv.DictReader(f):
            key = (row["scenario"], int(row["gap_us"]), row["ttl_label"])
            data[key] = {
                "r1_avg": float(row["r1_avg_fct_us"]),
                "r1_p99": float(row["r1_p99_fct_us"]),
                "r1_max": float(row["r1_max_fct_us"]),
                "r1_stale": int(row["r1_stale_ev"]),
                "r0_stale": int(row["r0_stale_ev"]),
                "drops": int(row["drops"]),
                "r1_frz_ex": int(row["r1_freeze_exits"]),
            }
    return data


def plot_heatmaps(data):
    fig, axes = plt.subplots(3, 3, figsize=(17.5, 11.2), constrained_layout=True)
    fig.suptitle(
        "Stage 6B: 5×5 Freshness (TTL / base_rtt) × Unaligned Idle Gap Grid vs. OPS — 32-Host 400G, 1:1 ACKs, L=1",
        fontsize=13.5, fontweight="bold",
    )

    col_specs = [
        ("r1_avg",   "Round-1 (Post-Gap) Avg FCT (µs)", "{:.1f}", "YlOrRd", True),
        ("r1_p99",   "Round-1 (Post-Gap) P99 FCT (µs)", "{:.1f}", "YlOrRd", True),
        ("r1_stale", "Round-1 Stale Evictions",          "{:d}",   "Blues",  False),
    ]
    x_labels = [lbl for _, lbl in TTL_COLS]
    y_labels = [f"{g} µs" for g in GAPS]

    for r_idx, (scen, scen_title) in enumerate(SCENARIOS):
        for c_idx, (mkey, title, fmt, cmap, star_min) in enumerate(col_specs):
            ax = axes[r_idx, c_idx]
            mat = np.full((len(GAPS), len(TTL_COLS)), np.nan)
            for i, g in enumerate(GAPS):
                for j, (tkey, _) in enumerate(TTL_COLS):
                    if mkey == "r1_stale" and tkey == "ops":
                        continue
                    mat[i, j] = data[(scen, g, tkey)][mkey]

            # Scale colors strictly on REPS columns (1..6) so OPS outliers don't compress REPS contrast
            reps_vals = mat[:, 1:]
            vmin = float(np.nanmin(reps_vals))
            vmax = float(np.nanmax(reps_vals))
            if vmax <= vmin:
                vmax = vmin + 1.0

            ax.imshow(mat, aspect="auto", cmap=cmap, vmin=vmin, vmax=vmax)

            # Grey-out OPS cell if N/A or far out-of-scale (>1.4x vmax)
            for i in range(len(GAPS)):
                ov = mat[i, 0]
                if not np.isfinite(ov) or ov > vmax * 1.4:
                    ax.add_patch(plt.Rectangle((-0.5, i - 0.5), 1.0, 1.0, facecolor="#e8eaed", edgecolor="white", linewidth=1.1))

            ax.axvline(0.5, color="#222222", linewidth=2.0)

            for i in range(len(GAPS)):
                row_reps = mat[i, 1:]
                best_val = float(np.nanmin(row_reps)) if star_min else None
                for j in range(len(TTL_COLS)):
                    v = mat[i, j]
                    if not np.isfinite(v):
                        txt, color, weight = "n/a", "#777777", "normal"
                    else:
                        txt = fmt.format(int(round(v)) if fmt == "{:d}" else v)
                        is_best = star_min and j >= 1 and abs(v - best_val) <= 0.05
                        if is_best:
                            txt += " ★"
                        if j == 0 and (not np.isfinite(v) or v > vmax * 1.4):
                            color = "#222222"
                        else:
                            norm = (v - vmin) / max(vmax - vmin, 1e-9)
                            color = "white" if norm > 0.62 else "#111111"
                        weight = "bold" if (is_best or j == 0) else "normal"
                    ax.text(j, i, txt, ha="center", va="center", fontsize=8.3, color=color, fontweight=weight)

            ax.set_xticks(range(len(TTL_COLS)))
            ax.set_xticklabels(x_labels, fontsize=8.5)
            ax.set_yticks(range(len(GAPS)))
            ax.set_yticklabels(y_labels, fontsize=9)
            if c_idx == 0:
                ax.set_ylabel(f"{scen_title}\n\nIdle Gap", fontsize=9.5, fontweight="bold")
            if r_idx == 0:
                ax.set_title(title, fontsize=10.5, fontweight="bold", pad=6)

            ax.set_xticks(np.arange(-0.5, len(TTL_COLS), 1), minor=True)
            ax.set_yticks(np.arange(-0.5, len(GAPS), 1), minor=True)
            ax.grid(which="minor", color="white", linestyle="-", linewidth=1.0)
            ax.tick_params(which="minor", bottom=False, left=False)

    out_path = OUT_DIR / "fig_6b_heatmaps.png"
    fig.savefig(out_path, dpi=180, bbox_inches="tight")
    plt.close(fig)
    print(f"Wrote {out_path}")


def load_r1_flows():
    flows = {}
    with open(FLOW_CSV_PATH, newline="") as f:
        for row in csv.DictReader(f):
            if int(row["round"]) != 1:
                continue
            key = (row["scenario"], int(row["gap_us"]), row["ttl_label"])
            flows.setdefault(key, []).append(float(row["fct_us"]))
    for k in flows:
        flows[k].sort()
    return flows


def plot_cdfs(flows):
    key_gaps = [12, 100, 400]
    styles = [
        ("base", "REPS TTL=∞ (Base)", "#1f77b4", "-",  2.4),
        ("1x",   "TTL = 1×RTT (8.3µs)",  "#d62728", "-",  1.9),
        ("2x",   "TTL = 2×RTT (16.7µs)", "#ff7f0e", "-",  2.1),
        ("5x",   "TTL = 5×RTT (41.7µs)", "#2ca02c", "-",  2.4),
        ("25x",  "TTL = 25×RTT (208µs)", "#9467bd", "-.", 2.0),
        ("ops",  "Oblivious (OPS)",      "#333333", "--", 1.9),
    ]

    fig, axes = plt.subplots(3, 3, figsize=(15.5, 10.2), sharey=True, constrained_layout=True)
    fig.suptitle(
        "Stage 6B: Round-1 (Post-Gap) Per-Flow FCT CDFs Across Unaligned Idle Gaps (12, 100, 400 µs)",
        fontsize=13.5, fontweight="bold",
    )

    for r_idx, (scen, scen_title) in enumerate(SCENARIOS):
        for c_idx, g in enumerate(key_gaps):
            ax = axes[r_idx, c_idx]
            for tkey, lbl, color, ls, lw in styles:
                xs = np.array(flows.get((scen, g, tkey), []), dtype=float)
                if xs.size == 0:
                    continue
                if tkey == "ops" and scen == "midgap_fail":
                    ax.text(
                        0.97, 0.06,
                        f"OPS off-scale\nmed {np.median(xs):.0f} / P99 {np.percentile(xs, 99):.0f} µs",
                        transform=ax.transAxes, fontsize=8.0, ha="right", va="bottom",
                        bbox=dict(boxstyle="round,pad=0.25", facecolor="#fff3cd", edgecolor="#d6a000"),
                    )
                    continue
                ys = np.arange(1, xs.size + 1) / xs.size
                ax.plot(xs, ys, label=lbl, color=color, linestyle=ls, linewidth=lw)

            if scen == "benign_asym":
                ax.set_xlim(48, 200)
            elif scen == "midgap_fail":
                ax.set_xlim(48, 115)
            else:
                ax.set_xlim(48, 265 if g >= 100 else 95)

            ax.set_ylim(0.0, 1.02)
            ax.grid(True, linestyle=":", alpha=0.6)
            if r_idx == 0:
                ax.set_title(f"Idle Gap = {g} µs", fontsize=11, fontweight="bold")
            if c_idx == 0:
                ax.set_ylabel(f"{scen_title}\nCDF", fontsize=9.5, fontweight="bold")
            ax.set_xlabel("Round-1 FCT (µs)", fontsize=9.5)
            if r_idx == 0 and c_idx == 2:
                ax.legend(fontsize=8.2, loc="lower right", framealpha=0.92)

    out_path = OUT_DIR / "fig_6b_cdf_key.png"
    fig.savefig(out_path, dpi=180, bbox_inches="tight")
    plt.close(fig)
    print(f"Wrote {out_path}")


if __name__ == "__main__":
    plot_heatmaps(load_summary())
    plot_cdfs(load_r1_flows())
