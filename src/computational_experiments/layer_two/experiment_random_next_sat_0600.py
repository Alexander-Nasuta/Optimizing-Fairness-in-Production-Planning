import functools

import wandb as wb

from computational_experiments.layer_two import instances_next_sat_0600 as instances
from computational_experiments.layer_two.experiment_greedy_tue_2200 import WANDB_PROJECT, WANDB_ENTITY
from computational_experiments.layer_two.experiment_random_tue_2200 import make_sweep_config, perform_run, \
    OPTIMISATION_STRATEGIES, REWARD_TYPES, N_RUNS

experiment_sweep_config = make_sweep_config(instances)


if __name__ == '__main__':
    sweep_id = wb.sweep(experiment_sweep_config, project=WANDB_PROJECT, entity=WANDB_ENTITY)
    wb.agent(sweep_id, function=functools.partial(perform_run, instances=instances),
             count=len(instances.SCENARIOS) * len(OPTIMISATION_STRATEGIES) * len(REWARD_TYPES) * N_RUNS,
             project=WANDB_PROJECT, entity=WANDB_ENTITY)
