"""
Run all MCTS experiments one after another: Tuesday (experiment_mcts_tue_2200), Saturday (experiment_mcts_sat_0600)
and next Saturday (experiment_mcts_next_sat_0600). Each experiment creates its own wandb sweep. The experiments run
sequentially, so that the measured run times are not distorted by parallel runs. If an experiment fails, the
following ones are not started (unless --continue-on-error is given).

Usage (with the project's Python environment):
    python src/computational_experiments/layer_two/run_mcts.py
    python src/computational_experiments/layer_two/run_mcts.py --dry-run   # only print the commands
"""
import argparse
import datetime
import pathlib
import subprocess
import sys
import time

SRC_DIR = pathlib.Path(__file__).resolve().parents[2]

EXPERIMENTS = [
    "computational_experiments.layer_two.experiment_mcts_tue_2200",
    "computational_experiments.layer_two.experiment_mcts_sat_0600",
    "computational_experiments.layer_two.experiment_mcts_next_sat_0600",
]


def run_sequentially(experiments: list[str], description: str) -> None:
    """Runs the experiment modules one after another (command line: --dry-run, --continue-on-error)."""
    parser = argparse.ArgumentParser(description=description, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="only print the commands")
    parser.add_argument("--continue-on-error", action="store_true",
                        help="start the remaining experiments even if one fails")
    args = parser.parse_args()

    failed = []
    for module in experiments:
        command = [sys.executable, "-m", module]
        print(f"[{datetime.datetime.now():%Y-%m-%d %H:%M:%S}] starting {module} (cwd: {SRC_DIR})", flush=True)
        if args.dry_run:
            print(f"    {' '.join(command)}", flush=True)
            continue
        start = time.perf_counter()
        result = subprocess.run(command, cwd=SRC_DIR)
        elapsed = time.perf_counter() - start
        print(f"[{datetime.datetime.now():%Y-%m-%d %H:%M:%S}] finished {module} with exit code {result.returncode} "
              f"after {datetime.timedelta(seconds=round(elapsed))}", flush=True)
        if result.returncode != 0:
            failed.append(module)
            if not args.continue_on_error:
                sys.exit(f"{module} failed (exit code {result.returncode}); the remaining experiments are not started")

    if failed:
        sys.exit(f"failed experiments: {failed}")


def main() -> None:
    run_sequentially(EXPERIMENTS, __doc__)


if __name__ == "__main__":
    main()
