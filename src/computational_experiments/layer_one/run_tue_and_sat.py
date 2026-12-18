"""
Run the layer one experiments one after another: first the Tuesday sweep (experiment_tue_2200), then the Saturday
sweep (experiment_sat_0600). The experiments run sequentially, so that the measured run times are not distorted by
parallel runs. If an experiment fails, the following ones are not started.

Usage (with the project's Python environment):
    python src/computational_experiments/layer_one/run_tue_and_sat.py
    python src/computational_experiments/layer_one/run_tue_and_sat.py --dry-run   # only print the commands
"""
import argparse
import datetime
import pathlib
import subprocess
import sys
import time

SRC_DIR = pathlib.Path(__file__).resolve().parents[2]

EXPERIMENTS = [
    "computational_experiments.layer_one.experiment_tue_2200",
    "computational_experiments.layer_one.experiment_sat_0600",
]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="only print the commands")
    args = parser.parse_args()

    for module in EXPERIMENTS:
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
            sys.exit(f"{module} failed (exit code {result.returncode}); the remaining experiments are not started")


if __name__ == "__main__":
    main()
