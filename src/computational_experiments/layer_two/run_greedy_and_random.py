"""
Run all greedy and random agent experiments one after another: greedy on Tuesday, Saturday and next Saturday, then
random on Tuesday, Saturday and next Saturday. Each experiment creates its own wandb sweep. The experiments run
sequentially, so that the measured run times are not distorted by parallel runs. If an experiment fails, the
following ones are not started (unless --continue-on-error is given).

Usage (with the project's Python environment):
    python src/computational_experiments/layer_two/run_greedy_and_random.py
    python src/computational_experiments/layer_two/run_greedy_and_random.py --dry-run   # only print the commands
"""
from computational_experiments.layer_two.run_mcts import run_sequentially

EXPERIMENTS = [
    f"computational_experiments.layer_two.experiment_{approach}_{setup}"
    for approach in ["greedy", "random"]
    for setup in ["tue_2200", "sat_0600", "next_sat_0600"]
]


def main() -> None:
    run_sequentially(EXPERIMENTS, __doc__)


if __name__ == "__main__":
    main()
