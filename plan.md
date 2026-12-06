I am modifying this REPS (`htsim` C++ / Python) repository to evaluate two independent extensions to the REPS circular buffer:
1. **Usage Lifespan (`usable_lifetime`, drain-to-zero / ACK+Reuse EVs)**: Allows a cached good EV to be reused up to `L` times before invalidation (targeting ACK coalescing and heavy-ECN scenarios where good ACKs arrive slower than packets are sent).
2. **Timestamp Freshness (`insert_timestamp` + TTL `T`)**: Tracks when an EV was cached and invalidates/discards entries older than `T` microseconds (targeting stale path state after idle/compute gaps during which network failures, recoveries, or traffic churn occur).

### IMPORTANT CONSTRAINTS
- **Existing Modifications:** This repository already has observational instrumentation (`RepsStats`, `-reps_stats_csv`, and `// [GAP-REPS instr]` comments in `uec.h`, `uec.cpp`, `main_uec.cpp`) plus experiment scripts under `artifact_scripts/`. Preserve these cleanly, reuse `usable_lifetime` and `RepsStats` instead of duplicating fields, and tag all new edits/flags with `// [GAP-REPS]` comments.
- **Step-by-Step Execution:** Break this work into the exact phases below. Complete ONE phase at a time, explain every file and line changed (and why), and wait for confirmation before moving to the next phase.
- **Strict Separation & Baseline Preservation:** Keep the two mechanisms completely orthogonal and independently toggleable via single-dash CLI flags (matching `main_uec.cpp` conventions) so we can run clean ablations across 4 modes:
  1. `baseline` (original REPS behavior: `lifespan = 1`, freshness disabled)
  2. `lifespan_only` (`lifespan = L`, freshness disabled)
  3. `freshness_only` (`lifespan = 1`, freshness TTL = `T`)
  4. `combined` (`lifespan = L`, freshness TTL = `T`)
- **Build & Execution Target:** Edits are committed locally and pushed via git, then compiled and executed on a CloudLab Ubuntu 22.04 LTS x86_64 instance (`htsim/sim/datacenter/htsim_uec`).

---

### PHASE 1: Codebase & Diff Audit (Read-Only) — *Completed*
1. Audited `git status` and `git diff b751588..HEAD`: confirmed existing changes are observational-only (`RepsStats` + `-reps_stats_csv`) and connection-mapping logic in `uec.cpp` is unmodified upstream code.
2. Located REPS buffer (`buffer_reps.h/.cpp`), datapath (`nextEntropy_freezing`, `processEv_freezing`, `rtxTimerExpired`, `startFlow`, `checkFinished` in `uec.cpp`), CLI parsing (`main_uec.cpp`), ACK coalescing (`UecSink::_accepted_bytes` in `uec.h`/`uec.cpp`), and timed failure injection (`failuregenerator.h/.cpp`, `failures_input/`).
3. Agreed on design decisions:
   - Reuse `Element::usable_lifetime` with **drain-to-zero** FIFO semantics (matching the paper's ACK+Reuse EVs).
   - Widen `UecSink::_accepted_bytes` from `uint16_t` to `uint32_t` to fix silent 16-bit wrap-around at 16:1 ACK coalescing (`-sack_threshold 64000`).
   - **Option B for Freezing Mode + TTL:** Bypass TTL during an active freeze so failure avoidance is not disrupted; when `TTL > 0`, also check `isFrozenMode() && now > can_exit_frozen_mode` at `startFlow()` so an *already-expired* inherited freeze exits immediately instead of replaying stale EVs for a full BDP before the first ACK arrives.

### PHASE 2: Data Structures & CLI Flags (No Behavior Change Yet) — *Completed*
1. Updated `CircularBufferREPS::Element` (`htsim/sim/buffer_reps.h/.cpp`):
   - Changed `usable_lifetime` from `int` to `uint16_t` (reused as the drain-to-zero reuse counter) and guarded decrements against unsigned underflow (also fixing the `< 0` off-by-one in `remove_frozen()`).
   - Added `uint64_t insert_timestamp = 0` (`simtime_picosec` = `uint64_t`), zeroed in constructor and `resetBuffer()`.
   - Added static `uint64_t ev_ttl_ps` (default `0`, disabled) and `setEvTtlPs(uint64_t ttl_ps)`; updated `setUsableLifetime()` to clamp `< 1` to `1` and set `compressed_acks = (repsMaxLifetimeEntropy > 1)`.
2. Fixed `UecSink::_accepted_bytes` (`htsim/sim/uec.h`):
   - Widened `uint16_t _accepted_bytes` → `uint32_t _accepted_bytes` (zero behavior change for `-sack_threshold <= 65535`, prevents silent overflow at 16:1 ACK coalescing).
3. Extended `UecSrc::RepsStats` (`htsim/sim/uec.h/.cpp`):
   - Added `uint64_t stale_evictions = 0` and appended `stale_evictions` to the `-reps_stats_csv` header and row.
4. Added clearly commented (`// [GAP-REPS]`) single-dash CLI flags in `htsim/sim/datacenter/main_uec.cpp` (defaulting to exact original REPS behavior):
   - `-reps_ev_lifespan <int>` (default `1`, range `[1, 65535]`)
   - `-reps_ev_ttl_us <double>` (default `0`, disabled; converted to picoseconds `× 1e6`)
   - `-reps_policy <baseline|lifespan|freshness|combined>` (validates flag orthogonality after argument parsing)
5. Ready for clean compilation check on CloudLab (`make -C htsim/sim && make -C htsim/sim/datacenter htsim_uec`) before moving to Phase 3.

### PHASE 3: Implement Lifespan & Freshness Logic — *Completed*
1. In `CircularBufferREPS` (`htsim/sim/buffer_reps.h/.cpp`):
   - `add(T element, uint64_t now_ps = 0)`: caches EV, sets `usable_lifetime = repsMaxLifetimeEntropy`, and records `insert_timestamp = now_ps`.
   - `evict_expired(uint64_t now_ps)`: when `ev_ttl_ps > 0`, scans from the oldest valid slot (`offset = (head - number_fresh_entropies + max_size) % max_size`), marks entries with `now_ps - insert_timestamp > ev_ttl_ps` invalid (`isValid = false`, `usable_lifetime = 0`, `number_fresh_entropies--`), stops at the first fresh entry, and returns the evicted count.
   - `remove_earliest_fresh()` & `remove_frozen()`: unified drain-to-zero lifespan decrement (identical to baseline when `L = 1`; reuses up to `L` times when `L > 1`).
2. In `UecSrc` (`htsim/sim/uec.cpp`):
   - `processEv_freezing()`: passes `eventlist().now()` into `circular_buffer_reps->add(path_id, eventlist().now())`.
   - `nextEntropy_freezing()`: in normal mode (`!isFrozenMode()`), calls `evict_expired(eventlist().now())` when `ev_ttl_ps > 0` and accumulates into `_reps_stats.stale_evictions` before checking `getNumberFreshEntropies() == 0`. Active Freezing Mode bypasses TTL.
   - `startFlow()` (**Option B**): when `_load_balancing_algo == FREEZING && ev_ttl_ps > 0 && isFrozenMode() && now > can_exit_frozen_mode`, exits the already-expired inherited freeze immediately (`setFrozenMode(false)`, `resetBuffer()`, `explore_counter = _bdp / _mtu`, `_reps_stats.freeze_exits++`). No effect when `ev_ttl_ps == 0`.
3. Ready to compile and verify on CloudLab before or alongside Phase 4.

### PHASE 4: Simulator Workloads & Test Cases — *Completed*
Added unified 4-mode evaluation & regression runner `artifact_scripts/gap_eval_policies.py` (standard-library Python, per-run directory isolation + `-other_location` failure caching) covering:
1. **Regression (`--suite regression`):** Confirms `-reps_policy baseline` matches unmodified default flags (and `orig_binary` if present) on `test_symm16.cm` (healthy + `-failed 1`).
2. **Freshness (`--suite freshness`):** 32-host 400G periodic 3-round bursts (`-connections_mapping`) across idle gaps `{100, 500, 2000} us` (`500 us` in `--smoke`) with 3 mid-gap perturbations:
   - `midfail`: timed 10% cable failure starting mid-gap (`-failures_input`).
   - `recover`: switch fails during Round 0 and recovers mid-gap (exercises **Option B** expired-freeze immediate exit).
   - `bgchurn`: shifting heavy background flows starting during the gap (congestion churn without hard link failure).
3. **Lifespan (`--suite lifespan`):** 128-host symmetric & asymmetric 8 MiB permutation sweeping ACK coalescing `1:1, 4:1, 8:1, 16:1` (`-sack_threshold 4000..64000`) across `L in {1, 2, 4, 8, 16}` plus `freshness` and `combined`.
4. **Combined (`--suite combined`):** 32-host idle-gap bursts + ACK coalescing (`8:1, 16:1`) + mid-gap cable failure & asymmetry across all 4 modes.
5. Prints a formatted summary table (`AvgFCT`, `P99FCT`, `MaxFCT`, `Drops`, `StaleEv`, `ReuseHit`, `RandEV`, `FrzExit`) and writes `summary.csv`.

### PHASE 5: Verification (on CloudLab) — *Completed*
1. **Regression check (`--suite regression`):** Passed (`REG_OK`) — both `default_no_flags` and `-reps_policy baseline` produced 100% bit-identical flow finish lines to unmodified `~/reps-baseline-bin/htsim_uec_orig` on `reg_sym16` and `reg_asym16`.
2. **4-mode smoke test (`--smoke`, saved in `~/gap-aware-reps/results/policy_eval_smoke/summary.csv`):**
   - `lifespan` (128-host asym, 1:1 vs 16:1): confirmed `freshness_T100` adds zero steady-state overhead (`StaleEv = 0`); at 16:1, `L=16` cuts P99/Max FCT (`635.4 -> 482.2 us` / `691.2 -> 502.6 us`) while trading off Avg FCT (`216.9 -> 299.8 us`) due to 16-packet drain-to-zero bursts.
   - `freshness` (32-host, 500 us gap): evicted 488 stale EVs in `midfail` and 280–456 in `recover`; Option B cut Avg FCT in `recover` (`104.6 -> 100.4 us`); `combined` achieved lowest drops in `midfail` (`223`).
   - `combined` (32-host, 500 us gap + 16:1 coalescing + mid-gap cable fail + asym): `lifespan_L16` alone amplified stale EVs catastrophically (`8,684` drops, `786.0 us` Max FCT, 2 flows unfinished); `combined_L16_T200` eliminated the blowup (`71` drops — 6.4x fewer than baseline and 122x fewer than `lifespan_L16`, all 96 flows finished, lowest P99 `314.2 us` and Max `337.5 us`).

---

### PHASE 6: Comprehensive Evaluation (One Stage at a Time, Separate `--out-dir` Each)
All Phase 6 stages include **`oblivious` (OPS)** alongside `baseline` REPS as a second baseline, store results in dedicated folders under `results/eval_6*/` (never overwriting `policy_eval_smoke/`), and emit graph-ready sorted `summary.csv` and `per_flow_fcts.csv` tables.

- **Stage 6A (DONE, commit `bc46355`) — Full `5 x 5` Lifespan x ACK Coalescing Grid + Oblivious Baseline (`artifact_scripts/gap_eval_lifespan_grid.py` -> `results/eval_6a_lifespan_grid/`):**
  - 128-host 2-tier 400G fat tree, 8 MiB permutation (`perm_n128_s8388608.cm`, mirroring paper Figs. 12–13).
  - 3 scenarios: `sym`, `asym` (`-failed 4 -down_ratio 0.25`), `fail5pct` (`5_percent_failed_cables.txt` + `-disable_trim`).
  - 5 ACK coalescing ratios `{1:1, 2:1, 4:1, 8:1, 16:1}` x (`oblivious` + REPS `L in {1, 2, 4, 8, 16}`) = **90 runs** (70.0 s).
  - Result: Under drain-to-zero reuse, `L = 2..4` is the Pareto sweet spot (cuts `asym` P99 by 24–35% and `fail5pct` drops by 50–79% with minimal `sym` overhead); `L >= 8` spikes `sym` ECN marks up to 7.2x via consecutive back-to-back microbursts.
- **Stage 6B — Full `5 x 5` Pure Freshness (`TTL / base_rtt`) x Unaligned Idle Gap Grid + Oblivious Baseline (`artifact_scripts/gap_eval_ttl_grid.py` -> `results/eval_6b_ttl_grid_v2/`):**
  - 32-host 2-tier 400G fat tree (`base_rtt = 8.33 us`), 2-round `2 MiB` bursts, `1:1` ACKs (`L=1`, full 100-entry buffer, disposable failure-cache priming for exact RNG parity).
  - 5 RTT-scaled TTL multipliers (`1x, 1.6x, 2x, 5x, 25x base_rtt` = `8.3, 13.3, 16.7, 41.7, 208.3 us`) + `TTL=inf` (baseline) + `oblivious` (OPS).
  - 5 unaligned idle gaps sitting strictly *between* TTLs (`0, 12, 25, 100, 400 us`), with mid-gap failure/recovery timed at the midpoint of each idle window.
  - 3 pure-freshness panels (parallel to Stage 6A's 3-row heatmap): `benign_asym` (isolates lower-bound false-eviction cliff), `midgap_fail` (1 spine switch outage at gap midpoint), `midgap_rec` (1 spine switch recovers at gap midpoint, `-exit_freeze 150000000`, exercises Option B) = **105 runs** (~15 s).
- **Stage 6C — Combined (`Lifespan + Freshness`) Showcase & Paper-Aligned Workloads (`artifact_scripts/gap_eval_workloads.py` -> `results/eval_6c_workloads/`):**
  - Uses empirically derived `(L*, k* x base_rtt)` from Stages 6A & 6B at `4:1` coalescing alongside `baseline_1to1` (original paper reference) and `oblivious`, across:
    - Flow sizes (`512 KB, 4 MiB, 8 MiB, 16 MiB` + periodic short/medium/long bursts).
    - Paper traffic patterns (Permutation, Tornado, 32-to-1 Incast, All-to-All, Periodic Ring AllReduce).
    - Topologies (2-tier 1:1, 3-tier 1:1 with RTT-scaled TTL & BDP, 2-tier 4:1 oversubscribed).
- **Stage 6D (Optional) — Round-Robin vs. Drain-to-Zero EV Reuse:**
  - Evaluate round-robin reuse across valid buffer entries vs. drain-to-zero to remove the `L >= 8` ECN microburst penalty identified in Stage 6A.

