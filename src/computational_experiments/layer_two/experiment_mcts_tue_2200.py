"""
MCTS (gymcts) for the Worker-Line allocation, using the search scheme of the prototype
(`_prototype/layer_two/experiment_mcts.py`):

- N_SIMULATIONS_PER_STEP = 3 simulations per decision step; a visited leaf is fully expanded (all valid actions).
- rollout: ROLLOUT_GREEDY_STEPS = 2 greedy steps (`best_eager_action`) from the leaf, evaluated with the scaled KPI
  score of the (partial) allocation.
- the search tree is kept between decision steps (`clear_mcts_tree_after_step=False`).

Differences to the prototype that do not change the decisions:
- the tree is not rendered after every step.
- valid actions are computed directly from the valid action tuples (same sorted list as `valid_action_list`, which
  builds the full action mask and is very slow for large action spaces).
- after each decision step the new search root is detached from its parent. Decisions only depend on the subtree of
  the current search root, so this frees the memory of the discarded part of the tree (each node stores a state).
"""
import pprint
import time
from types import ModuleType

import gymnasium as gym
import pandas as pd
import wandb as wb
from gymcts.gymcts_agent import SoloMCTSAgent
from gymcts.gymcts_gym_env import SoloMCTSGymEnv

from utils.logger import log
from utils.reproducibility import seed_everything, data_fingerprint, environment_info

from computational_experiments.layer_two.experiment_greedy_tue_2200 import WANDB_PROJECT, WANDB_ENTITY, \
    benchmark_instance_prefix, with_instance_prefix, \
    OPTIMISATION_WEIGHTS, REWARD_FAIRNESS_SIGNALS, DENSE_FAIRNESS_SIGNAL
from computational_experiments.layer_two import instances as tue_instances
from demonstrator.layer_two_worker_line_mdp import CrfWorkerAllocationEnv

# MCTS is run with the balanced weights only (greedy and random sweep all strategies and reward types)
OPTIMISATION_STRATEGIES = ["balanced"]
# MCTS is stochastic (random child selection after expansion): several runs (seeds) per scenario
N_RUNS = 10
N_SIMULATIONS_PER_STEP = 3
ROLLOUT_GREEDY_STEPS = 2


class CrfMCTSWrapper(SoloMCTSGymEnv, gym.Wrapper):

    def __init__(self, env: CrfWorkerAllocationEnv):
        gym.Wrapper.__init__(self, env)

    def load_state(self, state: pd.DataFrame) -> None:
        self.env.unwrapped.load_state(state)

    def is_terminal(self) -> bool:
        return self.env.unwrapped.is_terminal_state()

    def get_valid_actions(self) -> list[int]:
        # same (sorted) list as `valid_action_list()`, without building the full action mask
        env = self.env.unwrapped
        return sorted(env.action_tuple_to_action_idx(action_tuple) for action_tuple in env.valid_action_tuples())

    def rollout(self) -> float:
        for _ in range(ROLLOUT_GREEDY_STEPS):
            best_action = self.env.unwrapped.best_eager_action()
            if best_action is not None:
                self.env.step(best_action)

        return self.env.unwrapped.get_scaled_KPI_score(include_fairness=False)

    def get_state(self) -> pd.DataFrame:
        return self.env.unwrapped.get_state()


class DetachingMCTSAgent(SoloMCTSAgent):
    """SoloMCTSAgent that detaches the new search root from its parent after each step to free memory."""

    def perform_mcts_step(self, *args, **kwargs):
        action, next_node = super().perform_mcts_step(*args, **kwargs)
        next_node.parent = None
        return action, next_node


def solve_with_mcts(env: CrfWorkerAllocationEnv, n_sim: int = N_SIMULATIONS_PER_STEP) -> list[int]:
    env.reset()
    mcts_env = CrfMCTSWrapper(env)
    agent = DetachingMCTSAgent(
        env=mcts_env,
        clear_mcts_tree_after_step=False,
        render_tree_after_step=False,
        number_of_simulations_per_step=n_sim,
    )
    actions = agent.solve(render_tree_after_step=False)
    # the agent leaves the environment in the state of its last simulation: replay the selected actions
    env.reset()
    for action in actions:
        env.step(action)
    return actions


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
                'values': ["mcts"]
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

        scenario = instances.SCENARIOS[experiment_params["scenario"]]
        # metrics of the run are additionally logged with this prefix, e.g. INSTANCE_TUE_2200_V1/SCENARIO_1/experience
        instance_prefix = benchmark_instance_prefix(instances.LAYER_ONE_INSTANCE_NAME, experiment_params["scenario"])

        # unique, reproducible seed per (scenario, run); gymcts uses Python's random module
        random_seed = 1000 * scenario["seed"] + int(experiment_params["run_no"])
        seed_everything(random_seed)

        run.config.update({
            "random_seed": random_seed,
            "reward_fairness_signals": list(REWARD_FAIRNESS_SIGNALS),
            "dense_fairness_signal": DENSE_FAIRNESS_SIGNAL,
            "mcts_simulations_per_step": N_SIMULATIONS_PER_STEP,
            "mcts_rollout_greedy_steps": ROLLOUT_GREEDY_STEPS,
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
            dense_fairness_signal=DENSE_FAIRNESS_SIGNAL,
        )

        start = time.perf_counter()
        actions = solve_with_mcts(env, n_sim=N_SIMULATIONS_PER_STEP)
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
            "num_mcts_steps": len(actions),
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
             count=len(tue_instances.SCENARIOS) * len(OPTIMISATION_STRATEGIES) * N_RUNS,
             project=WANDB_PROJECT, entity=WANDB_ENTITY)
