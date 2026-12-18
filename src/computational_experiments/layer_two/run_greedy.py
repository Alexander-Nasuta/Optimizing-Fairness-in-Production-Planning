"""
Run all greedy experiments one after another: Tuesday (experiment_greedy_tue_2200), Saturday (experiment_greedy_sat_0600)
and next Saturday (experiment_greedy_next_sat_0600). Each experiment creates its own wandb sweep over all optimisation
strategies and reward types. The experiments run sequentially, so that the measured run times are not distorted by
parallel runs. If an experiment fails, the following ones are not started (unless --continue-on-error is given).

Usage (with the project's Python environment):
    python src/computational_experiments/layer_two/run_greedy.py
    python src/computational_experiments/layer_two/run_greedy.py --dry-run   # only print the commands
"""
from computational_experiments.layer_two.run_mcts import run_sequentially

EXPERIMENTS = [
    f"computational_experiments.layer_two.experiment_greedy_{setup}"
    for setup in ["tue_2200", "sat_0600", "next_sat_0600"]
]


def main() -> None:
    run_sequentially(EXPERIMENTS, __doc__)


if __name__ == "__main__":
    main()
