"""
Gymnasium wrapper for training and evaluating RL agents on Worker-Line allocation scenarios of different sizes.

Scenarios differ in their layer one output (setup: Tuesday, Saturday or next Saturday, see SETUPS) and in the number of
workers, so the observation and action spaces of `CrfWorkerAllocationEnv` differ as well.
`PaddedWorkerAllocationEnv` maps every scenario to fixed spaces of size (max_rows, max_workers):

- observation: the observation of the inner environment, zero-padded with additional rows and worker blocks and
  flattened. The worker blocks are reordered to the action order of the inner environment (workers sorted by id), so
  worker slot k refers to the same worker in the observation and the action.
- action: a = row * max_workers + worker. Padded rows and workers are always masked out (`action_masks`).

The scenario is replaced every `episodes_per_instance` episodes by `scenario_fn(instance_idx)`, which returns the
setup name and the scenario.
"""
from types import ModuleType
from typing import Any, Callable

import gymnasium as gym
import numpy as np

from computational_experiments.layer_two import instances as instances_tue_2200
from computational_experiments.layer_two import instances_sat_0600
from computational_experiments.layer_two import instances_next_sat_0600
from computational_experiments.layer_two.instance_generator import MAX_WORKERS_PER_GEOMETRY, MAX_SPARE_WORKERS
from demonstrator.layer_two_worker_line_mdp import CrfWorkerAllocationEnv, worker_decision_variables

N_WORKER_FIELDS = len(worker_decision_variables._fields)
N_SHIFT_CREWS = 3

# layer two instance modules (layer one output, order data and evaluation scenarios) per setup
SETUPS: dict[str, ModuleType] = {
    "tue_2200": instances_tue_2200,
    "sat_0600": instances_sat_0600,
    "next_sat_0600": instances_next_sat_0600,
}


def max_workers_bound(setups: list[str]) -> int:
    """
    Upper bound of the number of workers in a generated scenario: each of the three shift crews has at most as many
    workers as its most demanding interval requires (all lines active with the maximum number of workers per geometry)
    plus the maximum number of spare workers.
    """
    n_lines = max(len({elem["Resource"] for elem in SETUPS[setup].LAYER_ONE_OUTPUT}) for setup in setups)
    return N_SHIFT_CREWS * (n_lines * MAX_WORKERS_PER_GEOMETRY + MAX_SPARE_WORKERS)


def make_inner_env(setup: str, scenario: dict, env_kwargs: dict) -> CrfWorkerAllocationEnv:
    instances = SETUPS[setup]
    return CrfWorkerAllocationEnv(
        previous_step_output=instances.LAYER_ONE_OUTPUT,
        worker_availabilities=scenario["worker_availabilities"],
        geometry_line_mapping=scenario["geometry_line_mapping"],
        human_factor_data=scenario["human_factor_data"],
        start_timestamp=instances.START_TIMESTAMP,
        allocate_workers_on_the_same_line_if_possible=False,
        order_data=instances.ORDER_DATA,
        throughput_mapping=instances.THROUGHPUT_MAPPING,
        **env_kwargs,
    )


def padded_space_dimensions(setups: list[str]) -> (int, int, int):
    """
    Largest number of rows and workers over the evaluation scenarios of the setups and the generator bound, and the
    number of base (non-worker) columns of the observation.
    """
    rows, workers, base_columns = [], [max_workers_bound(setups)], set()
    for setup in setups:
        for scenario in SETUPS[setup].SCENARIOS.values():
            env = make_inner_env(setup, scenario, {})
            rows.append(env._n_rows)
            workers.append(env._n_workers)
            base_columns.add(env._state_as_numpy_array().shape[1] - env._n_workers * N_WORKER_FIELDS)
    assert len(base_columns) == 1, f"inconsistent number of base columns: {base_columns}"
    return max(rows), max(workers), base_columns.pop()


def allocation_metrics(env: CrfWorkerAllocationEnv) -> dict[str, float]:
    """KPIs, fairness scores and slot statistics of the (final) allocation of an environment."""
    experience, resilience, preference = env.get_KPIs()
    state = env.get_state()
    required_slots = int(state["required_workers"].sum())
    filled_slots = int(state["allocated_workers"].sum())
    return {
        "experience": float(experience),
        "resilience": float(resilience),
        "preference": float(preference),
        # fairness signal of the reward
        "fairness": float(env.get_fairness_metric(is_terminal=True)),
        **env.get_fairness_metrics(),
        **env.get_workload_fairness_metrics(),
        "scaled_kpi_score": float(env.get_scaled_KPI_score(include_fairness=False)),
        "num_workers": env.get_number_of_workers(),
        "num_intervals": env.get_number_of_intervals(),
        "num_rows": len(state),
        "required_slots": required_slots,
        "filled_slots": filled_slots,
        "unfilled_slots": required_slots - filled_slots,
    }


class PaddedWorkerAllocationEnv(gym.Env):
    metadata = {'render.modes': []}

    def __init__(self, *,
                 scenario_fn: Callable[[int], tuple[str, dict]],
                 env_kwargs: dict[str, Any],
                 max_rows: int,
                 max_workers: int,
                 n_base_columns: int,
                 episodes_per_instance: int = 5):
        super().__init__()
        self._scenario_fn = scenario_fn
        self._env_kwargs = env_kwargs
        self._max_rows = max_rows
        self._max_workers = max_workers
        self._n_base_columns = n_base_columns
        self._episodes_per_instance = episodes_per_instance

        self._row_width = n_base_columns + max_workers * N_WORKER_FIELDS
        self.observation_space = gym.spaces.Box(low=-np.inf, high=np.inf, shape=(max_rows * self._row_width,),
                                                dtype=np.float32)
        self.action_space = gym.spaces.Discrete(max_rows * max_workers)

        self._inner: CrfWorkerAllocationEnv | None = None
        self._setup: str | None = None
        self._scenario: dict | None = None
        self._episode_count = 0
        self._instance_idx = 0
        self._episode_reward = 0.0
        self._episode_length = 0
        # observation column -> padded column (reorders worker blocks to the action order)
        self._column_index: np.ndarray | None = None

    # --- scenario handling ---

    def _load_scenario(self, setup: str, scenario: dict) -> None:
        inner = make_inner_env(setup, scenario, self._env_kwargs)
        if inner._n_rows > self._max_rows or inner._n_workers > self._max_workers:
            raise ValueError(f"scenario (rows={inner._n_rows}, workers={inner._n_workers}) exceeds the padded spaces "
                             f"(rows={self._max_rows}, workers={self._max_workers})")
        worker_cols = inner._get_all_worker_cols()  # column order of the observation
        n_base_columns = inner._state_as_numpy_array().shape[1] - len(worker_cols) * N_WORKER_FIELDS
        if n_base_columns != self._n_base_columns:
            raise ValueError(f"unexpected number of base columns: {n_base_columns} != {self._n_base_columns}")

        column_index = list(range(n_base_columns))
        for worker_col in worker_cols:
            slot = inner._worker_to_idx_map[worker_col]  # action order
            start = n_base_columns + slot * N_WORKER_FIELDS
            column_index.extend(range(start, start + N_WORKER_FIELDS))
        self._column_index = np.asarray(column_index)

        self._inner = inner
        self._setup = setup
        self._scenario = scenario

    # --- padding ---

    def _padded_observation(self) -> np.ndarray:
        obs = self._inner._state_as_numpy_array()
        padded = np.zeros((self._max_rows, self._row_width), dtype=np.float32)
        padded[:obs.shape[0], self._column_index] = obs
        return padded.reshape(-1)

    def action_masks(self) -> np.ndarray:
        mask = np.zeros((self._max_rows, self._max_workers), dtype=bool)
        for row, worker in self._inner.valid_action_tuples():
            mask[row, worker] = True
        return mask.reshape(-1)

    # --- gym interface ---

    def reset(self, *, seed: int | None = None, options: dict | None = None) -> (np.ndarray, dict):
        super().reset(seed=seed)
        if self._inner is None or self._episode_count % self._episodes_per_instance == 0:
            self._load_scenario(*self._scenario_fn(self._instance_idx))
            self._instance_idx += 1
        else:
            self._inner.reset()
        self._episode_count += 1
        self._episode_reward = 0.0
        self._episode_length = 0
        return self._padded_observation(), {}

    def step(self, action: int) -> (np.ndarray, float, bool, bool, dict):
        row, worker = divmod(int(action), self._max_workers)
        reward = 0.0
        terminated = self._inner.is_terminal_state()
        # padded rows/workers are masked out; they are treated as no-ops if they are selected nevertheless
        if row < self._inner._n_rows and worker < self._inner._n_workers:
            _, reward, terminated, _, _ = self._inner.step(self._inner.action_tuple_to_action_idx((row, worker)))
            reward = float(reward)
        if not terminated and not self._inner.valid_action_tuples():
            terminated = True

        self._episode_reward += reward
        self._episode_length += 1

        info = {}
        if terminated:
            info["episode_metrics"] = allocation_metrics(self._inner) | {
                "episode_reward": self._episode_reward,
                "episode_length": self._episode_length,
                "scenario_seed": self._scenario.get("seed", -1),
                "instance_idx": self._instance_idx - 1,
                "episode_idx": self._episode_count - 1,
            }
            info["setup"] = self._setup
        return self._padded_observation(), reward, terminated, False, info

    @property
    def inner_env(self) -> CrfWorkerAllocationEnv:
        return self._inner

    @property
    def setup(self) -> str:
        return self._setup
