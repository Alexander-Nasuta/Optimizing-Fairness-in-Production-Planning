import pprint
import time
from types import ModuleType

import wandb as wb

from utils.logger import log
from utils.reproducibility import seed_everything, data_fingerprint, environment_info

from computational_experiments.layer_two import instances as tue_instances
from demonstrator.layer_two_worker_line_mdp import CrfWorkerAllocationEnv

WANDB_PROJECT = "optimizing-fairness"
WANDB_ENTITY = "querry"

SCENARIO_NAMES = list(tue_instances.SCENARIOS.keys())
OPTIMISATION_STRATEGIES = ["balanced", "preference", "experience", "resilience"]
# only preference fairness enters the reward (experience and resilience fairness are logged for evaluation only)
REWARD_FAIRNESS_SIGNALS = ("preference",)
# sparse: fairness term at the end of the episode; dense: potential-based shaping of the fairness term (Ng et al. 1999)
REWARD_TYPES = ["sparse", "dense"]
# default for experiments without a reward type sweep (MCTS)
DENSE_FAIRNESS_SIGNAL = False


def make_sweep_config(instances: ModuleType) -> dict:
    """Sweep over all scenarios of a layer two instance module."""
    return {
        'method': 'grid',
        'metric': {
            'name': 'time',
            'goal': 'minimize'
        },
        'parameters': {
            "approach": {
                'values': ["greedy"]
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
        }
    }


experiment_sweep_config = make_sweep_config(tue_instances)

# (resilience, preference, experience, fairness) weights of Equation (19)
OPTIMISATION_WEIGHTS = {
    "resilience": (1, 0, 0, 1),
    "preference": (0, 1, 0, 1),
    "experience": (0, 0, 1, 1),
    "balanced": (1, 1, 1, 1),
}


def benchmark_instance_prefix(layer_one_instance: str, scenario_name: str) -> str:
    """Name of a benchmark instance (layer one instance and scenario), e.g. INSTANCE_TUE_2200_V1/SCENARIO_1."""
    return f"{layer_one_instance}/{scenario_name}"


def with_instance_prefix(prefix: str, metrics: dict) -> dict:
    """
    The metrics under their plain names (to compare runs of different instances in one column) and additionally
    prefixed with the name of the benchmark instance (`benchmark_instance_prefix`).
    """
    return metrics | {f"{prefix}/{key}": value for key, value in metrics.items()}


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

        # greedy is deterministic; seeding keeps all approaches (greedy, MCTS, RL) on the same footing
        random_seed = scenario["seed"]
        seed_everything(random_seed)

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
        scaled_kpi_score = env.greedy_rollout_sparse()
        end = time.perf_counter()

        elapsed = end - start

        experience, resilience, preference = env.get_KPIs()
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
    wb.agent(sweep_id, function=perform_run, count=len(SCENARIO_NAMES) * len(OPTIMISATION_STRATEGIES) * len(REWARD_TYPES),
             project=WANDB_PROJECT, entity=WANDB_ENTITY)
