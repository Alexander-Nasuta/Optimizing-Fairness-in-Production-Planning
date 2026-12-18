import pprint
import time
from types import ModuleType

import numpy as np
import wandb as wb

from utils.logger import log
from utils.reproducibility import seed_everything, data_fingerprint, environment_info

from computational_experiments.layer_two.experiment_greedy_tue_2200 import WANDB_PROJECT, WANDB_ENTITY, \
    benchmark_instance_prefix, with_instance_prefix, \
    SCENARIO_NAMES, OPTIMISATION_WEIGHTS, REWARD_FAIRNESS_SIGNALS
from computational_experiments.layer_two import instances as tue_instances
from demonstrator.layer_two_worker_line_mdp import CrfWorkerAllocationEnv

# the random agent selects uniformly random valid actions, independent of the reward: a sweep over the reward
# parametrizations and reward types would only repeat the same allocations. The paper reports Balanced/sparse.
OPTIMISATION_STRATEGIES = ["balanced"]
REWARD_TYPES = ["sparse"]
# the random agent is stochastic: several runs (seeds) per scenario
N_RUNS = 10


def make_sweep_config(instances: ModuleType) -> dict:
    """Sweep over all scenarios of a layer two instance module, N_RUNS seeds each."""
    return {
        'method': 'grid',
        'metric': {
            'name': 'time',
            'goal': 'minimize'
        },
        'parameters': {
            "approach": {
                'values': ["random"]
            },
            "layer_one_instance": {
                'values': [instances.LAYER_ONE_INSTANCE_NAME]
            },
            "scenario": {
                'values': list(instances.SCENARIOS.keys())
            },
            "optimisation": {
                'values': OPTIMISATION_STRATEGIES
            },
            "reward": {
                'values': REWARD_TYPES
            },
            "run_no": {
                'values': list(range(1, N_RUNS + 1))
            },
        }
    }


experiment_sweep_config = make_sweep_config(tue_instances)


def perform_run(instances: ModuleType = tue_instances):
    """One run of the sweep. `instances` is the layer two instance module (default: Tuesday)."""
    with wb.init(
            sync_tensorboard=False,
            monitor_gym=False,
            save_code=True,
    ) as run:
        log.info(f"run name: {run.name}, run id: {run.id}")

        experiment_params = wb.config
        log.info(f"experiment params: {pprint.pformat(experiment_params)}")

        optimisation_target = experiment_params["optimisation"]
        if optimisation_target not in OPTIMISATION_WEIGHTS:
            raise NotImplementedError(f"unknown optimisation target: {optimisation_target}")
        RESILIENCE_WEIGHT, PREFERENCE_WEIGHT, EXPERIENCE_WEIGHT, FAIRNESS_WEIGHT = OPTIMISATION_WEIGHTS[optimisation_target]
        if experiment_params["reward"] not in REWARD_TYPES:
            raise NotImplementedError(f"unknown reward type: {experiment_params['reward']}")
        dense_fairness_signal = experiment_params["reward"] == "dense"

        scenario = instances.SCENARIOS[experiment_params["scenario"]]
        # metrics of the run are additionally logged with this prefix, e.g. INSTANCE_TUE_2200_V1/SCENARIO_1/experience
        instance_prefix = benchmark_instance_prefix(instances.LAYER_ONE_INSTANCE_NAME, experiment_params["scenario"])

        # unique, reproducible seed per (scenario, run)
        random_seed = 1000 * scenario["seed"] + int(experiment_params["run_no"])
        seed_everything(random_seed)
        rng = np.random.default_rng(random_seed)

        run.config.update({
            "random_seed": random_seed,
            "reward_fairness_signals": list(REWARD_FAIRNESS_SIGNALS),
            "dense_fairness_signal": dense_fairness_signal,
            # fingerprints to verify that runs used identical input data
            "layer_one_output_fingerprint": data_fingerprint(instances.LAYER_ONE_OUTPUT),
            "order_data_fingerprint": data_fingerprint(instances.ORDER_DATA),
            "scenario_fingerprint": data_fingerprint(scenario),
        } | environment_info())

        wb.log({
            "RESILIENCE_WEIGHT": RESILIENCE_WEIGHT,
            "PREFERENCE_WEIGHT": PREFERENCE_WEIGHT,
            "EXPERIENCE_WEIGHT": EXPERIENCE_WEIGHT,
            "FAIRNESS_WEIGHT": FAIRNESS_WEIGHT,
            "scenario_seed": scenario["seed"],
        })

        env = CrfWorkerAllocationEnv(
            previous_step_output=instances.LAYER_ONE_OUTPUT,
            worker_availabilities=scenario["worker_availabilities"],
            geometry_line_mapping=scenario["geometry_line_mapping"],
            human_factor_data=scenario["human_factor_data"],
            start_timestamp=instances.START_TIMESTAMP,
            allocate_workers_on_the_same_line_if_possible=False,
            order_data=instances.ORDER_DATA,
            throughput_mapping=instances.THROUGHPUT_MAPPING,
            resilience_weight=RESILIENCE_WEIGHT,
            preference_weight=PREFERENCE_WEIGHT,
            experience_weight=EXPERIENCE_WEIGHT,
            fairness_weight=FAIRNESS_WEIGHT,
            reward_fairness_signals=REWARD_FAIRNESS_SIGNALS,
            dense_fairness_signal=dense_fairness_signal,
        )

        start = time.perf_counter()
        cumulative_reward = float(env.random_rollout(rng=rng))
        end = time.perf_counter()

        elapsed = end - start

        experience, resilience, preference = env.get_KPIs()
        scaled_kpi_score = env.get_scaled_KPI_score(include_fairness=False)
        # fairness signal of the reward (preference fairness only, as configured)
        fairness = env.get_fairness_metric(is_terminal=True)
        # fairness scores for evaluation (not part of the reward): preference, experience, resilience and total
        # (mean of the three); working hours, physical load and night shifts (Jain's index)
        fairness_metrics = env.get_fairness_metrics() | env.get_workload_fairness_metrics()

        state = env.get_state()
        required_slots = int(state["required_workers"].sum())
        filled_slots = int(state["allocated_workers"].sum())

        allocations_dict = env.get_worker_allocation(filter_no_workers_assigned=True)

        wb.log(with_instance_prefix(instance_prefix, {
            "run_time": float(elapsed),
            "time": float(elapsed),
            "experience": experience,
            "resilience": resilience,
            "preference": preference,
            "fairness": fairness,
            **fairness_metrics,
            "scaled_kpi_score": scaled_kpi_score,
            "cumulative_reward": cumulative_reward,
            "num_workers": env.get_number_of_workers(),
            "num_intervals": env.get_number_of_intervals(),
            "num_rows": len(state),
            "required_slots": required_slots,
            "filled_slots": filled_slots,
            "unfilled_slots": required_slots - filled_slots,
        }))
        # identical fingerprints <=> identical worker allocations
        run.summary["allocation_fingerprint"] = data_fingerprint(allocations_dict)
        run.summary[f"{instance_prefix}/allocation_fingerprint"] = run.summary["allocation_fingerprint"]

        log.info(f"Allocations: \n{pprint.pformat(allocations_dict)}")
        log.info(f"KPIs: experience={experience:.2f}, resilience={resilience:.2f}, preference={preference:.2f}, "
                 f"fairness={fairness:.2f}, fairness metrics={pprint.pformat(fairness_metrics)}")


if __name__ == '__main__':
    sweep_id = wb.sweep(experiment_sweep_config, project=WANDB_PROJECT, entity=WANDB_ENTITY)
    wb.agent(sweep_id, function=perform_run,
             count=len(SCENARIO_NAMES) * len(OPTIMISATION_STRATEGIES) * len(REWARD_TYPES) * N_RUNS,
             project=WANDB_PROJECT, entity=WANDB_ENTITY)
