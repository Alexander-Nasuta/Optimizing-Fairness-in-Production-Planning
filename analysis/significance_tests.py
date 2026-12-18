"""
Statistical tests of the worker-line allocation benchmark (Section "Benchmark Results" of the paper).

The per-run results are stored on Weights & Biases (public project `querry/optimizing-fairness`,
https://forge.coreweave.com/wandb/querry/optimizing-fairness/). The script
downloads the runs of the layer two experiments once into a local CSV cache (`--fetch`) and computes all tests from
this cache:

- Exact two-sided Wilcoxon signed-rank tests, pairing approaches / parametrizations by workforce scenario
  (3 horizons x 5 scenarios = 15 pairs). For the stochastic approaches (Random, MCTS), the mean over the ten seeds per
  scenario is used.
- Friedman test over the four reward parametrizations of Greedy.

For every comparison the mean difference over the 15 scenarios is printed together with the per-scenario minimum and
maximum, the number of scenarios with a positive difference, and the p-value. Note that the ranges quoted in the paper
are means over the 15 scenarios; the per-scenario ranges are wider.

Run selection (mirrors the tables of the paper):
- reward type "sparse" (fairness term at the end of the episode; dense shaping is not reported),
- RL: the `balanced_sparse` model (job type "benchmark"),
- MCTS: 3 simulations per step,
- if a configuration was run more than once, the most recent finished run is used.

Usage (from the repository root, with the project's Python environment):
    python analysis/significance_tests.py --fetch    # download the runs from wandb into the cache, then test
    python analysis/significance_tests.py            # test using the cached CSV
"""
import argparse
import itertools
import pathlib
import sys

import numpy as np
import pandas as pd
from scipy import stats

WANDB_PATH = "querry/optimizing-fairness"
DEFAULT_CACHE = pathlib.Path(__file__).parent / "data" / "layer_two_runs.csv"

HORIZONS = {
    "INSTANCE_TUE_2200_V1": "Tuesday",
    "INSTANCE_SAT_0600_V1": "Saturday",
    "INSTANCE_NEXT_SAT_0600_V1": "Next Sat.",
}
KPIS = ["preference", "experience", "resilience"]
FAIRNESS = ["fairness_preference", "fairness_experience", "fairness_resilience"]
METRICS = KPIS + FAIRNESS
PARAMETRIZATIONS = ["balanced", "preference", "experience", "resilience"]
CONFIG_KEYS = ["approach", "layer_one_instance", "scenario", "optimisation", "reward", "run_no", "rl_variant",
               "mcts_simulations_per_step"]


# --------------------------------------------------------------------------------------------------------------------
# data
# --------------------------------------------------------------------------------------------------------------------

def fetch_runs(cache: pathlib.Path) -> None:
    """Downloads config and summary of all finished layer two benchmark runs into `cache`."""
    import wandb

    api = wandb.Api(timeout=120)
    filters = {"$and": [{"state": "finished"}, {"config.approach": {"$in": ["greedy", "random", "mcts", "rl"]}}]}
    rows = []
    # lazy=False: load the full config of each run (lazily loaded runs have an empty config)
    for i, run in enumerate(api.runs(WANDB_PATH, filters=filters, per_page=500, lazy=False)):
        config = {key: run.config.get(key) for key in CONFIG_KEYS}
        if config["layer_one_instance"] not in HORIZONS:
            continue
        summary = run.summary
        rows.append({"run_id": run.id, "created_at": run.created_at, "job_type": run.job_type} | config | {
            metric: summary.get(metric) for metric in METRICS + ["run_time"]
        })
        if (i + 1) % 100 == 0:
            print(f"  fetched {i + 1} runs ...", file=sys.stderr)
    cache.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_csv(cache, index=False)
    print(f"wrote {len(rows)} runs to {cache}")


def load_runs(cache: pathlib.Path) -> pd.DataFrame:
    """Loads the cache and applies the run selection described in the module docstring."""
    df = pd.read_csv(cache)
    df = df.dropna(subset=METRICS)

    is_sparse = df["reward"].isna() | (df["reward"] == "sparse")
    is_rl_ok = (df["approach"] != "rl") | ((df["rl_variant"] == "balanced_sparse") & (df["job_type"] == "benchmark"))
    is_mcts_ok = (df["approach"] != "mcts") | (df["mcts_simulations_per_step"].fillna(3) == 3)
    df = df[is_sparse & is_rl_ok & is_mcts_ok].copy()

    df["optimisation"] = df["optimisation"].fillna("balanced")
    df["run_no"] = df["run_no"].fillna(0).astype(int)
    df["horizon"] = df["layer_one_instance"].map(HORIZONS)
    # one run per configuration: the most recent one
    key = ["approach", "layer_one_instance", "scenario", "optimisation", "run_no"]
    df = df.sort_values("created_at").drop_duplicates(subset=key, keep="last")
    return df


def per_scenario(df: pd.DataFrame, approach: str, optimisation: str = "balanced") -> pd.DataFrame:
    """Per-scenario means (over the seeds) of an approach, indexed by (layer one instance, scenario)."""
    sel = df[(df["approach"] == approach) & (df["optimisation"] == optimisation)]
    return sel.groupby(["layer_one_instance", "scenario"])[METRICS + ["run_time"]].mean()


# --------------------------------------------------------------------------------------------------------------------
# tests
# --------------------------------------------------------------------------------------------------------------------

def wilcoxon(x: pd.Series, y: pd.Series) -> float:
    """Exact two-sided Wilcoxon signed-rank test of paired samples; 1.0 if all differences are zero."""
    diff = (x - y).to_numpy()
    if np.allclose(diff, 0):
        return 1.0
    try:
        return float(stats.wilcoxon(x, y, alternative="two-sided", method="exact").pvalue)
    except ValueError:  # exact distribution unavailable (e.g. zero differences): normal approximation
        return float(stats.wilcoxon(x, y, alternative="two-sided", method="approx").pvalue)


def compare(label: str, a: pd.DataFrame, b: pd.DataFrame, metrics: list[str]) -> list[dict]:
    """Paired comparison a - b per metric (in percentage points)."""
    a, b = a.align(b, join="inner", axis=0)
    rows = []
    for metric in metrics:
        diff = 100 * (a[metric] - b[metric])
        rows.append({
            "comparison": label,
            "metric": metric,
            "n": len(diff),
            "mean_diff_pp": diff.mean(),
            "min_diff_pp": diff.min(),
            "max_diff_pp": diff.max(),
            "n_positive": int((diff > 0).sum()),
            "p": wilcoxon(a[metric], b[metric]),
        })
    return rows


def format_table(rows: list[dict]) -> str:
    table = pd.DataFrame(rows)
    return table.to_string(index=False, formatters={
        "mean_diff_pp": "{:+.1f}".format,
        "min_diff_pp": "{:+.1f}".format,
        "max_diff_pp": "{:+.1f}".format,
        "p": lambda p: f"{p:.2g}" if p >= 1e-3 else "<0.001",
    })


def summary_table(df: pd.DataFrame) -> str:
    """Mean +- std over all runs per approach, horizon and parametrization (cf. the layer two table of the paper)."""
    grouped = df.groupby(["approach", "horizon", "optimisation"], sort=False)
    out = grouped[METRICS].agg(lambda s: f"{100 * s.mean():.1f} ± {100 * s.std():.1f}")
    out.insert(0, "n", grouped.size())
    out.insert(1, "run_time [s]", grouped["run_time"].agg(lambda s: f"{s.mean():.2f} ± {s.std():.2f}"))
    return out.to_string()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--fetch", action="store_true", help="download the runs from wandb into the cache first")
    parser.add_argument("--cache", type=pathlib.Path, default=DEFAULT_CACHE, help="CSV cache of the runs")
    args = parser.parse_args()

    if args.fetch or not args.cache.exists():
        fetch_runs(args.cache)
    df = load_runs(args.cache)

    print("=" * 120)
    print("Runs per approach, horizon and parametrization (values in %, cf. the layer two table of the paper)")
    print("=" * 120)
    print(summary_table(df))

    greedy = per_scenario(df, "greedy")
    random_ = per_scenario(df, "random")
    mcts = per_scenario(df, "mcts")
    rl = per_scenario(df, "rl")

    print("\n" + "=" * 120)
    print("Approaches (Balanced parametrization), paired by scenario, Wilcoxon signed-rank (exact, two-sided)")
    print("=" * 120)
    rows = []
    rows += compare("Greedy - Random", greedy, random_, METRICS)
    rows += compare("MCTS - Random", mcts, random_, METRICS)
    rows += compare("MCTS - Greedy", mcts, greedy, METRICS)
    rows += compare("RL - Random", rl, random_, METRICS)
    print(format_table(rows))

    print("\nRun time ratios (per-scenario mean run time):")
    for label, a, b in [("MCTS / Greedy", mcts, greedy), ("MCTS / Random", mcts, random_),
                        ("Greedy / Random", greedy, random_)]:
        a, b = a.align(b, join="inner", axis=0)
        ratio = a["run_time"] / b["run_time"]
        print(f"  {label}: mean {ratio.mean():.1f}, min {ratio.min():.1f}, max {ratio.max():.1f}")

    print("\n" + "=" * 120)
    print("Greedy reward parametrizations")
    print("=" * 120)
    by_param = {p: per_scenario(df, "greedy", p) for p in PARAMETRIZATIONS}
    common = by_param["balanced"].index
    for p in PARAMETRIZATIONS:
        common = common.intersection(by_param[p].index)
    print(f"Friedman test over {PARAMETRIZATIONS} ({len(common)} scenarios):")
    for metric in METRICS:
        samples = [by_param[p].loc[common, metric] for p in PARAMETRIZATIONS]
        result = stats.friedmanchisquare(*samples)
        print(f"  {metric:22s} chi2 = {result.statistic:6.2f}, p = {result.pvalue:.2g}")

    rows = []
    for target in ["preference", "experience", "resilience"]:
        for other in PARAMETRIZATIONS:
            if other != target:
                rows += compare(f"Greedy {target} - Greedy {other}", by_param[target], by_param[other], [target])
    print("\nEach single-objective parametrization vs. every other parametrization (target human factor):")
    print(format_table(rows))

    rows = []
    for target in ["preference", "experience", "resilience"]:
        rows += compare(f"Greedy {target} - Greedy balanced", by_param[target], by_param["balanced"],
                        [f"fairness_{target}"])
    print("\nFairness of the target factor, single-objective vs. Balanced:")
    print(format_table(rows))

    rows = []
    for a, b in itertools.combinations(["preference", "resilience"], 2):
        rows += compare(f"Greedy {a} - Greedy {b}", by_param[a], by_param[b], FAIRNESS)
    print("\nConflicting pair preference / resilience, all fairness scores:")
    print(format_table(rows))


if __name__ == "__main__":
    main()
