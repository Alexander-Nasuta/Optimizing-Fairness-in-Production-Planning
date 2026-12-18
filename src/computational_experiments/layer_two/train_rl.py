"""
Train a MaskablePPO agent (sb3-contrib) for the Worker-Line allocation of the fixed layer one outputs of the setups
Tuesday (INSTANCE_TUE_2200_V1), Saturday (INSTANCE_SAT_0600_V1) and next Saturday (INSTANCE_NEXT_SAT_0600_V1), see
`rl_env.SETUPS`. A single policy is trained for all selected setups (`--setups`, default: all three).

Training uses randomly generated scenarios (worker availabilities, human factors, geometry line mapping) created with
`instance_generator.generate_scenario`. The scenario changes every `--episodes-per-instance` episodes; the setup of the
next scenario rotates through the selected setups, so all setups are used equally often (note that the episodes of the
longer setups have more steps). The training scenario seeds start at `--train-seed-offset` and never overlap with the
seeds of the evaluation scenarios (the `SCENARIOS` of each setup, used by the greedy and random experiments). After
training, the agent is evaluated deterministically on these evaluation scenarios.

Observation and action spaces are padded with zeros to the largest size over all selected setups (see `rl_env.py`),
so a single policy can be applied to all scenarios.

Metrics are logged to wandb at the end of every training episode (episode/* for all setups, episode_<setup>/* per
setup), after every PPO update (train/*) and for the final evaluation (eval/*).

Example:
    python -m computational_experiments.layer_two.train_rl --timesteps 1000000 --optimisation balanced
"""
import argparse
import collections
import pathlib
import pprint
import time

import numpy as np
import torch
import wandb as wb
from sb3_contrib import MaskablePPO
from stable_baselines3.common.callbacks import BaseCallback
from stable_baselines3.common.vec_env import DummyVecEnv, VecNormalize

from utils.logger import log
from utils.reproducibility import seed_everything, data_fingerprint, environment_info

from computational_experiments.layer_one.instances import INSTANCES
from computational_experiments.layer_two.experiment_greedy_tue_2200 import WANDB_PROJECT, WANDB_ENTITY, \
    OPTIMISATION_WEIGHTS
from computational_experiments.layer_two.instance_generator import generate_scenario
from computational_experiments.layer_two.rl_env import SETUPS, PaddedWorkerAllocationEnv, padded_space_dimensions, \
    N_WORKER_FIELDS

MODEL_DIR = pathlib.Path(__file__).parent / "models"

# With the large padded action space (>15k actions), the float32 rounding error of the summed action probabilities can
# exceed the tolerance (1e-6) of torch's distribution argument validation, which then raises although the probabilities
# are valid. The validation is therefore disabled; non-finite values are caught by EpisodeMetricsCallback instead.
torch.distributions.Distribution.set_default_validate_args(False)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    # training budget
    parser.add_argument("--timesteps", type=int, default=100_000, help="total number of training timesteps")
    parser.add_argument("--setups", nargs="+", choices=list(SETUPS), default=list(SETUPS),
                        help="setups (layer one outputs) used for training and evaluation")
    # reward function
    parser.add_argument("--optimisation", choices=list(OPTIMISATION_WEIGHTS), default="balanced",
                        help="weights of the human factors in the reward (Equation 19)")
    parser.add_argument("--fairness-weight", type=float, default=None,
                        help="overrides the fairness weight of the chosen optimisation target")
    parser.add_argument("--reward-fairness-signals", nargs="+", default=["preference"],
                        choices=["preference", "experience", "resilience"],
                        help="human factors whose fairness enters the fairness term of the reward")
    parser.add_argument("--dense-fairness-signal", action="store_true",
                        help="potential-based shaping of the fairness term (Ng et al. 1999)")
    # training scenarios
    parser.add_argument("--episodes-per-instance", type=int, default=5,
                        help="number of episodes before the training scenario is replaced")
    parser.add_argument("--train-seed-offset", type=int, default=100_000,
                        help="first seed of the generated training scenarios")
    # PPO
    parser.add_argument("--gamma", type=float, default=1.0, help="discount factor (also used for the shaping)")
    parser.add_argument("--learning-rate", type=float, default=3e-4)
    parser.add_argument("--n-steps", type=int, default=2048, help="rollout length per environment and update")
    parser.add_argument("--batch-size", type=int, default=64)
    parser.add_argument("--n-epochs", type=int, default=10)
    parser.add_argument("--gae-lambda", type=float, default=0.95)
    parser.add_argument("--n-envs", type=int, default=1, help="number of parallel training environments")
    parser.add_argument("--normalize-observations", action=argparse.BooleanOptionalAction, default=True,
                        help="normalise observations with running statistics (VecNormalize)")
    parser.add_argument("--seed", type=int, default=0, help="random seed of the agent")
    # tracking
    parser.add_argument("--wandb-mode", choices=["online", "offline", "disabled"], default="online")
    return parser.parse_args(argv)


class EpisodeMetricsCallback(BaseCallback):
    """Logs the metrics of every finished training episode and the PPO training statistics to wandb."""

    def __init__(self, setups: list[str]):
        super().__init__()
        self._setups = setups
        self._timesteps_per_setup = collections.Counter()
        self._episodes_per_setup = collections.Counter()

    def _on_step(self) -> bool:
        for info in self.locals["infos"]:
            if "episode_metrics" not in info:
                continue
            setup = info["setup"]
            metrics = info["episode_metrics"]
            self._timesteps_per_setup[setup] += metrics["episode_length"]
            self._episodes_per_setup[setup] += 1
            total_timesteps = sum(self._timesteps_per_setup.values())
            wb.log({"global_step": self.num_timesteps}
                   | {f"episode/{key}": value for key, value in metrics.items()}
                   | {"episode/setup_idx": self._setups.index(setup)}
                   | {f"episode_{setup}/{key}": value for key, value in metrics.items()}
                   | {f"setups/timestep_share_{s}": self._timesteps_per_setup[s] / total_timesteps
                      for s in self._setups}
                   | {f"setups/episodes_{s}": self._episodes_per_setup[s] for s in self._setups})
        return True

    def _on_rollout_start(self) -> None:
        # replaces torch's distribution validation (disabled above): stop if an update produced non-finite weights
        non_finite = [name for name, p in self.model.policy.named_parameters() if not torch.isfinite(p).all()]
        if non_finite:
            raise FloatingPointError(f"non-finite policy parameters after update: {non_finite}")

    def _on_rollout_end(self) -> None:
        # statistics of the previous PPO update (train/*) and rollout timing (time/*)
        values = {key: value for key, value in self.model.logger.name_to_value.items()
                  if key.startswith("train/") or key.startswith("time/")}
        if values:
            wb.log({"global_step": self.num_timesteps} | values)


def deterministic_rollout(model: MaskablePPO, vec_normalize: VecNormalize | None,
                          env: PaddedWorkerAllocationEnv) -> dict:
    """
    One deterministic episode of the agent on the (already reset) environment. Returns the info dict of the last step
    (with the episode metrics), the wall time of the episode, the number of steps and the cumulative reward.
    """
    obs = env._padded_observation()
    terminated = False
    info = {}
    n_steps = 0
    cumulative_reward = 0.0
    start = time.perf_counter()
    while not terminated:
        policy_obs = vec_normalize.normalize_obs(obs) if vec_normalize is not None else obs
        action, _ = model.predict(policy_obs, deterministic=True, action_masks=env.action_masks())
        obs, reward, terminated, _, info = env.step(int(action))
        n_steps += 1
        cumulative_reward += float(reward)
    elapsed = time.perf_counter() - start
    return {"info": info, "run_time": elapsed, "num_steps": n_steps, "cumulative_reward": cumulative_reward}


def evaluate(model: MaskablePPO, vec_normalize: VecNormalize | None, setups: list[str], env_kwargs: dict,
             env_dims: dict) -> list[dict]:
    """Deterministic rollouts of the trained agent on the evaluation scenarios of the setups."""
    results = []
    for setup in setups:
        for name, scenario in SETUPS[setup].SCENARIOS.items():
            env = PaddedWorkerAllocationEnv(scenario_fn=lambda _, s=scenario, st=setup: (st, s),
                                            env_kwargs=env_kwargs, episodes_per_instance=1, **env_dims)
            env.reset()
            rollout = deterministic_rollout(model, vec_normalize, env)
            allocations = env.inner_env.get_worker_allocation(filter_no_workers_assigned=True)
            results.append({"setup": setup, "scenario": name, "run_time": rollout["run_time"]}
                           | rollout["info"]["episode_metrics"]
                           | {"allocation_fingerprint": data_fingerprint(allocations)})
            log.info(f"evaluation {setup} {name}: {pprint.pformat(results[-1])}")
    return results


def env_kwargs_from_args(args: argparse.Namespace) -> dict:
    """Reward configuration of the environment (weights of Equation 19, fairness term) from the training arguments."""
    resilience_weight, preference_weight, experience_weight, fairness_weight = OPTIMISATION_WEIGHTS[args.optimisation]
    if args.fairness_weight is not None:
        fairness_weight = args.fairness_weight
    return {
        "resilience_weight": resilience_weight,
        "preference_weight": preference_weight,
        "experience_weight": experience_weight,
        "fairness_weight": fairness_weight,
        "reward_fairness_signals": tuple(args.reward_fairness_signals),
        "dense_fairness_signal": args.dense_fairness_signal,
        "fairness_shaping_gamma": args.gamma,
    }


def train(args: argparse.Namespace, model_path: pathlib.Path | None = None, extra_config: dict | None = None,
          run_evaluation: bool = True) -> pathlib.Path:
    """
    Trains a model with the given arguments (see `parse_args`) in its own wandb run and saves it (and the VecNormalize
    statistics) to `model_path` (default: models/maskable_ppo_<setups>_<optimisation>_<run name>). Returns the model
    path without the .zip suffix. `extra_config` is added to the wandb config; with `run_evaluation`, the agent is
    evaluated on the evaluation scenarios after training.
    """
    setups = args.setups

    env_kwargs = env_kwargs_from_args(args)
    resilience_weight = env_kwargs["resilience_weight"]
    preference_weight = env_kwargs["preference_weight"]
    experience_weight = env_kwargs["experience_weight"]
    fairness_weight = env_kwargs["fairness_weight"]

    max_rows, max_workers, n_base_columns = padded_space_dimensions(setups)
    env_dims = {"max_rows": max_rows, "max_workers": max_workers, "n_base_columns": n_base_columns}
    observation_size = max_rows * (n_base_columns + max_workers * N_WORKER_FIELDS)

    config = vars(args) | {
        "approach": "rl",
        "algorithm": "MaskablePPO",
        "layer_one_instances": [SETUPS[setup].LAYER_ONE_INSTANCE_NAME for setup in setups],
        "RESILIENCE_WEIGHT": resilience_weight,
        "PREFERENCE_WEIGHT": preference_weight,
        "EXPERIENCE_WEIGHT": experience_weight,
        "FAIRNESS_WEIGHT": fairness_weight,
        "max_rows": max_rows,
        "max_workers": max_workers,
        "observation_size": observation_size,
        "action_space_size": max_rows * max_workers,
        "rollout_buffer_observations_gb": args.n_steps * args.n_envs * observation_size * 4 / 1e9,
    } | {
        f"{setup}_{key}_fingerprint": data_fingerprint(getattr(SETUPS[setup], attr))
        for setup in setups
        for key, attr in (("layer_one_output", "LAYER_ONE_OUTPUT"), ("order_data", "ORDER_DATA"),
                          ("evaluation_scenarios", "SCENARIOS"))
    } | environment_info() | (extra_config or {})

    with wb.init(project=WANDB_PROJECT, entity=WANDB_ENTITY, config=config, mode=args.wandb_mode, job_type="train",
                 sync_tensorboard=False, monitor_gym=False, save_code=True) as run:
        log.info(f"run name: {run.name}, run id: {run.id}")
        log.info(f"config: {pprint.pformat(config)}")
        for prefix in ["episode", "train", "time", "setups"] + [f"episode_{setup}" for setup in setups]:
            wb.define_metric(f"{prefix}/*", step_metric="global_step")

        seed_everything(args.seed)

        def make_env(rank: int):
            def scenario_fn(instance_idx: int) -> (str, dict):
                # the setups are used in turn (equally often); disjoint, reproducible scenario seeds per environment
                setup = setups[instance_idx % len(setups)]
                instances = SETUPS[setup]
                seed = args.train_seed_offset + rank * 1_000_000 + instance_idx
                scenario = generate_scenario(INSTANCES[instances.LAYER_ONE_INSTANCE_NAME],
                                             instances.LAYER_ONE_SOLUTION_SOLVER_TIME, seed)
                return setup, scenario

            return lambda: PaddedWorkerAllocationEnv(scenario_fn=scenario_fn, env_kwargs=env_kwargs,
                                                     episodes_per_instance=args.episodes_per_instance, **env_dims)

        vec_env = DummyVecEnv([make_env(rank) for rank in range(args.n_envs)])
        vec_normalize = None
        if args.normalize_observations:
            vec_env = vec_normalize = VecNormalize(vec_env, norm_obs=True, norm_reward=False, gamma=args.gamma)

        model = MaskablePPO(
            "MlpPolicy",
            vec_env,
            gamma=args.gamma,
            learning_rate=args.learning_rate,
            n_steps=args.n_steps,
            batch_size=args.batch_size,
            n_epochs=args.n_epochs,
            gae_lambda=args.gae_lambda,
            seed=args.seed,
            device="cpu",
            verbose=0,
        )

        log.info(f"training for {args.timesteps} timesteps on {setups} ...")
        start = time.perf_counter()
        model.learn(total_timesteps=args.timesteps, callback=EpisodeMetricsCallback(setups), progress_bar=True)
        training_time = time.perf_counter() - start
        wb.log({"training_time": training_time})
        run.summary["training_time"] = training_time

        if model_path is None:
            model_path = MODEL_DIR / f"maskable_ppo_{'+'.join(setups)}_{args.optimisation}_{run.name or 'local'}"
        model_path.parent.mkdir(parents=True, exist_ok=True)
        model.save(model_path)
        if vec_normalize is not None:
            vec_normalize.save(f"{model_path}_vecnormalize.pkl")
        log.info(f"model saved to {model_path}.zip")
        run.summary["model_path"] = f"{model_path}.zip"

        if not run_evaluation:
            return model_path

        # evaluation on the scenarios of the greedy and random experiments
        if vec_normalize is not None:
            vec_normalize.training = False
        results = evaluate(model, vec_normalize, setups, env_kwargs, env_dims)

        columns = list(results[0].keys())
        wb.log({"eval/results": wb.Table(columns=columns, data=[[r[c] for c in columns] for r in results])})
        numeric_keys = [k for k in columns if isinstance(results[0][k], (int, float))]
        for result in results:
            for key in numeric_keys + ["allocation_fingerprint"]:
                run.summary[f"eval/{result['setup']}/{result['scenario']}/{key}"] = result[key]
        for setup in setups:
            setup_results = [r for r in results if r["setup"] == setup]
            for key in numeric_keys:
                run.summary[f"eval/{setup}/mean/{key}"] = float(np.mean([r[key] for r in setup_results]))
                run.summary[f"eval/{setup}/std/{key}"] = float(np.std([r[key] for r in setup_results]))
    return model_path


def main() -> None:
    train(parse_args())


if __name__ == '__main__':
    main()
