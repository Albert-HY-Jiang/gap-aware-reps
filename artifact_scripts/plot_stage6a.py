#!/usr/bin/env python3
"""
[GAP-REPS] Stage 6A Visualization: 5x5 Lifespan x ACK Coalescing Grid + Oblivious (OPS).

Reads results/eval_6a_lifespan_grid/summary.csv and produces:
  1. fig_6a_heatmaps.png : 3x3 annotated heatmap matrix (sym / asym / fail5pct x Avg FCT, P99 FCT, ECN/Drops)
                           with OPS reference column and ★ marking the best REPS L per ACK ratio row.
  2. fig_6a_curves.png   : 2x3 line-plot comparison across ACK coalescing ratios (Avg FCT & P99 FCT)
                           plus mechanism comparison (fail5pct drops vs. sym ECN bursts).
"""

import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

REPO = Path(__file__).resolve().parent.parent
OUT_DIR = REPO / "results" / "eval_6a_lifespan_grid"
CSV_PATH = OUT_DIR / "summary.csv"
FLOW_CSV_PATH = OUT_DIR / "per_flow_fcts.csv"

SCENARIOS = [
    ("sym", "Symmetric (Healthy)"),
    ("asym", "Asymmetric (4 links @ 1/4 BW)"),
    ("fail5pct", "Hard Failure (5% cables, no trim)"),
]
ACK_RATIOS = [1, 2, 4, 8, 16]
LIFESPANS = [1, 2, 4, 8, 16]


def load_data():
    data = {}
    with open(CSV_PATH, newline="") as f:
        for row in csv.DictReader(f):
            key = (row["scenario"], int(row["ack_ratio"]), row["algo"], int(row["lifespan"]))
            data[key] = {
                "avg": float(row["avg_fct_us"]),
                "median": float(row["median_fct_us"]),
                "p95": float(row["p95_fct_us"]),
                "p99": float(row["p99_fct_us"]),
                "max": float(row["max_fct_us"]),
                "drops": int(row["drops"]),
                "reuse_hits": int(row["reuse_hits"]),
                "rand_evs": int(row["rand_evs"]),
                "ack_ecn": int(row["ack_ecn"]),
                "freeze_entries": int(row["freeze_entries"]),
            }
    return data


def plot_heatmaps(data):
    fig, axes = plt.subplots(3, 3, figsize=(16.5, 11.5), constrained_layout=True)
    fig.suptitle(
        "Stage 6A: 5×5 Lifespan (L) × ACK Coalescing Grid vs. Oblivious (OPS) — 128-Host 400G, 8 MiB Perm",
        fontsize=14, fontweight="bold",
    )

    col_specs = [
        ("avg", "Avg FCT (µs)", "{:.1f}", "YlOrRd"),
        ("p99", "P99 FCT (µs)", "{:.1f}", "YlOrRd"),
        ("mech", None, None, "PuBuGn"),
    ]

    x_labels = ["OPS", "L=1\n(Base)", "L=2", "L=4", "L=8", "L=16"]
    y_labels = [f"{r}:1" for r in ACK_RATIOS]

    for r_idx, (scen, scen_title) in enumerate(SCENARIOS):
        for c_idx, (metric, col_title, fmt, cmap_name) in enumerate(col_specs):
            ax = axes[r_idx, c_idx]

            # Third column adapts to the most informative mechanism metric per scenario
            if metric == "mech":
                if scen == "fail5pct":
                    mkey = "drops"
                    title = "Packet Drops"
                    mfmt = "{:,.0f}"
                    cmap = "OrRd"
                    show_ops = True
                else:
                    mkey = "ack_ecn"
                    title = "ECN-Marked ACKs (k)"
                    mfmt = "{:.1f}k"
                    cmap = "PuRd"
                    show_ops = False
            else:
                mkey = metric
                title = col_title
                mfmt = fmt
                cmap = cmap_name
                show_ops = True

            # Build 5x6 matrix (col 0 = OPS, cols 1..5 = REPS L=1..16)
            mat = np.full((len(ACK_RATIOS), 6), np.nan)
            for i, ratio in enumerate(ACK_RATIOS):
                if show_ops:
                    val = data[(scen, ratio, "oblivious", 0)][mkey]
                    mat[i, 0] = val / 1000.0 if mkey == "ack_ecn" else val
                for j, lv in enumerate(LIFESPANS):
                    val = data[(scen, ratio, "reps", lv)][mkey]
                    mat[i, j + 1] = val / 1000.0 if mkey == "ack_ecn" else val

            # Normalize colormap strictly on REPS columns (1..5) so OPS outliers (e.g., 5300us) don't wash out REPS contrast
            reps_vals = mat[:, 1:]
            vmin = float(np.nanmin(reps_vals))
            vmax = float(np.nanmax(reps_vals))

            # Draw REPS columns with color scale, and OPS column in neutral light gray if out-of-scale
            disp = mat.copy()
            im = ax.imshow(disp, aspect="auto", cmap=cmap, vmin=vmin, vmax=vmax)

            # Grey-out OPS column when show_ops is False or when OPS is far beyond REPS range (>1.5x vmax)
            for i in range(len(ACK_RATIOS)):
                ops_v = mat[i, 0]
                if not show_ops or (np.isfinite(ops_v) and ops_v > vmax * 1.45):
                    ax.add_patch(plt.Rectangle((-0.5, i - 0.5), 1.0, 1.0, facecolor="#e8eaed", edgecolor="white", linewidth=1.2))

            # Visual divider between OPS and REPS
            ax.axvline(0.5, color="#222222", linewidth=2.0)

            # Annotate cells & star best REPS cell per row (lowest value)
            for i in range(len(ACK_RATIOS)):
                best_j = int(np.nanargmin(mat[i, 1:])) + 1
                for j in range(6):
                    v = mat[i, j]
                    if not np.isfinite(v):
                        txt = "n/a"
                        color = "#777777"
                        weight = "normal"
                    else:
                        txt = mfmt.format(v)
                        if j == best_j:
                            txt += " ★"
                        # Choose legible text color
                        if j == 0 and (not show_ops or v > vmax * 1.45):
                            color = "#222222"
                        else:
                            norm = (v - vmin) / max(vmax - vmin, 1e-9)
                            color = "white" if norm > 0.62 else "#111111"
                        weight = "bold" if (j == best_j or j == 0) else "normal"
                    ax.text(j, i, txt, ha="center", va="center", fontsize=8.5, color=color, fontweight=weight)

            ax.set_xticks(range(6))
            ax.set_xticklabels(x_labels, fontsize=9)
            ax.set_yticks(range(len(ACK_RATIOS)))
            ax.set_yticklabels(y_labels, fontsize=9)
            if c_idx == 0:
                ax.set_ylabel(f"{scen_title}\n\nACK Ratio", fontsize=9.5, fontweight="bold")
            if r_idx == 0 or metric == "mech":
                ax.set_title(title, fontsize=10.5, fontweight="bold", pad=6)

            # Subtle gridlines between cells
            ax.set_xticks(np.arange(-0.5, 6, 1), minor=True)
            ax.set_yticks(np.arange(-0.5, len(ACK_RATIOS), 1), minor=True)
            ax.grid(which="minor", color="white", linestyle="-", linewidth=1.0)
            ax.tick_params(which="minor", bottom=False, left=False)

    out_path = OUT_DIR / "fig_6a_heatmaps.png"
    fig.savefig(out_path, dpi=180, bbox_inches="tight")
    plt.close(fig)
    print(f"Wrote {out_path}")


def plot_curves(data):
    fig, axes = plt.subplots(2, 3, figsize=(16.0, 8.8), constrained_layout=True)
    fig.suptitle(
        "Stage 6A: FCT Scaling vs. ACK Coalescing Ratio (REPS Lifespan L=1..16 vs. OPS)",
        fontsize=13.5, fontweight="bold",
    )

    colors = {
        1: "#1f77b4",
        2: "#2ca02c",
        4: "#ff7f0e",
        8: "#d62728",
        16: "#9467bd",
    }
    markers = {1: "o", 2: "s", 4: "^", 8: "D", 16: "v"}
    x_pos = np.arange(len(ACK_RATIOS))
    x_labels = [f"{r}:1" for r in ACK_RATIOS]

    for r_idx, (metric, ylabel) in enumerate([("avg", "Avg FCT (µs)"), ("p99", "P99 FCT (µs)")]):
        for c_idx, (scen, scen_title) in enumerate(SCENARIOS):
            ax = axes[r_idx, c_idx]

            for lv in LIFESPANS:
                ys = [data[(scen, r, "reps", lv)][metric] for r in ACK_RATIOS]
                lbl = "REPS L=1 (Baseline)" if lv == 1 else f"REPS L={lv}"
                lw = 2.6 if lv in (1, 2, 4) else 2.0
                ax.plot(x_pos, ys, label=lbl, color=colors[lv], marker=markers[lv], linewidth=lw, markersize=6)

            ops_ys = [data[(scen, r, "oblivious", 0)][metric] for r in ACK_RATIOS]
            if scen != "fail5pct":
                ax.plot(x_pos, ops_ys, label="Oblivious (OPS)", color="#444444", linestyle="--", marker="x", linewidth=2.0, markersize=6)
            else:
                # OPS is 1,700 - 5,300 us (off-scale by ~8x); annotate clearly at top of plot
                ax.text(
                    0.03, 0.94,
                    f"OPS off-scale: {min(ops_ys):.0f}–{max(ops_ys):.0f} µs (8–10× worse)",
                    transform=ax.transAxes, fontsize=8.5, va="top",
                    bbox=dict(boxstyle="round,pad=0.3", facecolor="#fff3cd", edgecolor="#d6a000"),
                )

            if r_idx == 0:
                ax.set_title(scen_title, fontsize=11, fontweight="bold")
            if c_idx == 0:
                ax.set_ylabel(ylabel, fontsize=10, fontweight="bold")
            if r_idx == 1:
                ax.set_xlabel("ACK Coalescing Ratio", fontsize=10)

            ax.set_xticks(x_pos)
            ax.set_xticklabels(x_labels, fontsize=9.5)
            ax.grid(True, linestyle=":", alpha=0.6)

            if r_idx == 0 and c_idx == 0:
                ax.legend(fontsize=8.5, loc="upper left", framealpha=0.92)

    out_path = OUT_DIR / "fig_6a_curves.png"
    fig.savefig(out_path, dpi=180, bbox_inches="tight")
    plt.close(fig)
    print(f"Wrote {out_path}")


def load_flow_fcts():
    flows = {}
    if not FLOW_CSV_PATH.exists():
        return flows
    with open(FLOW_CSV_PATH, newline="") as f:
        for row in csv.DictReader(f):
            key = (row["scenario"], int(row["ack_ratio"]), row["algo"], int(row["lifespan"]))
            flows.setdefault(key, []).append(float(row["fct_us"]))
    for k in flows:
        flows[k].sort()
    return flows


def draw_cdf_panel(ax, flows, scen, ratio, logx_fail=False):
    colors = {
        1: "#1f77b4",
        2: "#2ca02c",
        4: "#ff7f0e",
        8: "#d62728",
        16: "#9467bd",
    }
    for lv in LIFESPANS:
        xs = np.array(flows.get((scen, ratio, "reps", lv), []), dtype=float)
        if xs.size == 0:
            continue
        ys = np.arange(1, xs.size + 1) / xs.size
        lbl = "REPS L=1 (Base)" if lv == 1 else f"REPS L={lv}"
        lw = 2.3 if lv in (1, 2, 4) else 1.8
        ax.plot(xs, ys, label=lbl, color=colors[lv], linewidth=lw)

    ops_xs = np.array(flows.get((scen, ratio, "oblivious", 0), []), dtype=float)
    if ops_xs.size > 0:
        ops_ys = np.arange(1, ops_xs.size + 1) / ops_xs.size
        if scen != "fail5pct" or logx_fail:
            ax.plot(ops_xs, ops_ys, label="Oblivious (OPS)", color="#333333", linestyle="--", linewidth=1.9)
        else:
            ax.text(
                0.97, 0.06,
                f"OPS off-scale\nmed {np.median(ops_xs):.0f} / P99 {np.percentile(ops_xs, 99):.0f} µs",
                transform=ax.transAxes, fontsize=7.5, ha="right", va="bottom",
                bbox=dict(boxstyle="round,pad=0.25", facecolor="#fff3cd", edgecolor="#d6a000"),
            )

    if scen == "fail5pct" and logx_fail:
        ax.set_xscale("log")
        ax.set_xlim(170, 6200)
    elif scen == "fail5pct":
        ax.set_xlim(175, 780)
    elif scen == "asym":
        ax.set_xlim(175, 770)
    else:
        ax.set_xlim(175, 425)

    ax.set_ylim(0.0, 1.02)
    ax.grid(True, linestyle=":", alpha=0.6)


def plot_cdfs(flows):
    if not flows:
        print(f"Skipping CDF plots: {FLOW_CSV_PATH} not found.")
        return

    # 1. Full 3 x 5 grid across every scenario and ACK ratio (linear x, zoomed on fail5pct REPS)
    fig, axes = plt.subplots(3, 5, figsize=(20.0, 10.5), sharey=True, constrained_layout=True)
    fig.suptitle(
        "Stage 6A: Per-Flow FCT CDFs Across All Scenarios & ACK Coalescing Ratios (128 Flows, 8 MiB Perm)",
        fontsize=14, fontweight="bold",
    )
    for r_idx, (scen, scen_title) in enumerate(SCENARIOS):
        for c_idx, ratio in enumerate(ACK_RATIOS):
            ax = axes[r_idx, c_idx]
            draw_cdf_panel(ax, flows, scen, ratio, logx_fail=False)
            if r_idx == 0:
                ax.set_title(f"ACK Coalescing {ratio}:1", fontsize=11, fontweight="bold")
            if c_idx == 0:
                ax.set_ylabel(f"{scen_title}\nCDF", fontsize=9.5, fontweight="bold")
            if r_idx == 2:
                ax.set_xlabel("FCT (µs)", fontsize=9.5)
            if r_idx == 0 and c_idx == 4:
                ax.legend(fontsize=8.0, loc="lower right", framealpha=0.92)

    out_all = OUT_DIR / "fig_6a_cdf_all.png"
    fig.savefig(out_all, dpi=170, bbox_inches="tight")
    plt.close(fig)
    print(f"Wrote {out_all}")

    # 2. Report-focused 3 x 3 grid at 1:1, 4:1, 16:1 (with log-x on fail5pct so OPS appears directly)
    key_ratios = [1, 4, 16]
    fig, axes = plt.subplots(3, 3, figsize=(15.0, 10.2), sharey=True, constrained_layout=True)
    fig.suptitle(
        "Stage 6A: Key Per-Flow FCT CDF Comparisons (1:1, 4:1, 16:1 ACK Coalescing)",
        fontsize=13.5, fontweight="bold",
    )
    for r_idx, (scen, scen_title) in enumerate(SCENARIOS):
        for c_idx, ratio in enumerate(key_ratios):
            ax = axes[r_idx, c_idx]
            draw_cdf_panel(ax, flows, scen, ratio, logx_fail=(scen == "fail5pct"))
            if r_idx == 0:
                ax.set_title(f"ACK Coalescing {ratio}:1", fontsize=11, fontweight="bold")
            if c_idx == 0:
                lbl = f"{scen_title} (log-x)\nCDF" if scen == "fail5pct" else f"{scen_title}\nCDF"
                ax.set_ylabel(lbl, fontsize=9.5, fontweight="bold")
            if r_idx == 2:
                ax.set_xlabel("FCT (µs, log scale)", fontsize=9.5)
            else:
                ax.set_xlabel("FCT (µs)", fontsize=9.5)
            if r_idx == 1 and c_idx == 2:
                ax.legend(fontsize=8.5, loc="lower right", framealpha=0.92)

    out_key = OUT_DIR / "fig_6a_cdf_key.png"
    fig.savefig(out_key, dpi=180, bbox_inches="tight")
    plt.close(fig)
    print(f"Wrote {out_key}")


if __name__ == "__main__":
    d = load_data()
    plot_heatmaps(d)
    plot_curves(d)
    plot_cdfs(load_flow_fcts())
