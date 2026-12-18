"""
RL experiment for the Worker-Line allocation (MaskablePPO, see `train_rl.py`).

1. Training: one model per reward variant (RL_VARIANTS), trained on generated scenarios of all three setups (Tuesday,
   Saturday, next Saturday; one padded policy for all of them). Every training is a wandb run of its own
   (job_type "train", same metrics as `train_rl.py`). The models are saved to
   models/experiment_rl_<variant>_<timesteps>steps_seed<seed>.zip (+ _vecnormalize.pkl).
   - balanced_sparse: balanced weights, preference fairness at the end of the episode (as in the greedy and random
     experiments).
   - balanced_dense: balanced weights, potential-based shaping of the same fairness term (Ng et al. 1999).
2. Benchmark: a wandb sweep (job_type "benchmark") over the reward variants and the 15 benchmark scenarios
   (SCENARIO_1-5 of Tuesday, Saturday and next Saturday). Each run solves one scenario with the saved model
   (deterministic policy) and logs the same metrics as the greedy and random experiments.

Usage:
    python -m computational_experiments.layer_two.experiment_rl
    python -m computational_experiments.layer_two.experiment_rl --skip-training  # benchmark with the saved models
"""
import argparse
import functools
import pathlib
import pprint

import wandb as wb
from sb3_contrib import MaskablePPO
from stable_baselines3.common.vec_env import DummyVecEnv, VecNormalize

from utils.logger import log
from utils.reproducibility import seed_everything, data_fingerprint, environment_info

from computational_experiments.layer_two import train_rl
from computational_experiments.layer_two.experiment_greedy_tue_2200 import WANDB_PROJECT, WANDB_ENTITY, \
    benchmark_instance_prefix, with_instance_prefix
from computational_experiments.layer_two.rl_env import SETUPS, PaddedWorkerAllocationEnv, padded_space_dimensions, \
    allocation_metrics

# reward variants: arguments of train_rl.py
RL_VARIANTS = {
    "balanced_sparse": ["--optimisation", "balanced"],
    "balanced_dense": ["--optimisation", "balanced", "--dense-fairness-signal"],
}
TIMESTEPS = 500_000
TRAINING_SEED = 0

# benchmark scenarios: layer one instance -> setup
SETUP_BY_LAYER_ONE_INSTANCE = {instances.LAYER_ONE_INSTANCE_NAME: setup for setup, instances in SETUPS.items()}
SCENARIO_NAMES = list(SETUPS["tue_2200"].SCENARIOS.keys())
assert all(list(instances.SCENARIOS.keys()) == SCENARIO_NAMES for instances in SETUPS.values())


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--timesteps", type=int, default=TIMESTEPS, help="training timesteps per model")
    parser.add_argument("--seed", type=int, default=TRAINING_SEED, help="random seed of the training")
    parser.add_argument("--variants", nargs="+", choices=list(RL_VARIANTS), default=list(RL_VARIANTS),
                        help="reward variants to train and benchmark")
    parser.add_argument("--skip-training", action="store_true",
                        help="only run the benchmark with previously saved models")
    parser.add_argument("--wandb-mode", choices=["online", "offline", "disabled"], default="online",
                        help="wandb mode of the training runs")
    return parser.parse_args()


def model_path(variant: str, timesteps: int, seed: int) -> pathlib.Path:
    return train_rl.MODEL_DIR / f"experiment_rl_{variant}_{timesteps}steps_seed{seed}"


def training_args(variant: str, timesteps: int, seed: int, wandb_mode: str = "online") -> argparse.Namespace:
    """Arguments of train_rl.py for a reward variant (all other settings: defaults of train_rl.py)."""
    return train_rl.parse_args(RL_VARIANTS[variant] + ["--timesteps", str(timesteps), "--seed", str(seed),
                                                       "--setups", *SETUPS, "--wandb-mode", wandb_mode])


@functools.cache
def load_model(path: pathlib.Path) -> (MaskablePPO, VecNormalize | None, dict):
    """Loads a saved model with its VecNormalize statistics; also returns the padded space dimensions."""
    max_rows, max_workers, n_base_columns = padded_space_dimensions(list(SETUPS))
    env_dims = {"max_rows": max_rows, "max_workers": max_workers, "n_base_columns": n_base_columns}
    model = MaskablePPO.load(path, device="cpu")

    vec_normalize = None
    vec_normalize_path = pathlib.Path(f"{path}_vecnormalize.pkl")
    if vec_normalize_path.exists():
        # VecNormalize needs an environment with the same spaces; only its statistics are used
        dummy_env = DummyVecEnv([lambda: PaddedWorkerAllocationEnv(
            scenario_fn=lambda _: ("tue_2200", SETUPS["tue_2200"].SCENARIOS[SCENARIO_NAMES[0]]),
            env_kwargs={}, episodes_per_instance=1, **env_dims)])
        vec_normalize = VecNormalize.load(str(vec_normalize_path), dummy_env)
        vec_normalize.training = False
    return model, vec_normalize, env_dims


def make_sweep_config(variants: list[str]) -> dict:
    """Sweep over the reward variants and all benchmark scenarios (deterministic policy: one run each)."""
    return {
        'method': 'grid',
        'metric': {
            'name': 'time',
            'goal': 'minimize'
        },
        'parameters': {
            "approach": {
                'values': ["rl"]
            },
            "rl_variant": {
                'values': variants
            },
            "layer_one_instance": {
                'values': list(SETUP_BY_LAYER_ONE_INSTANCE.keys())
            },
            "scenario": {
                'values': SCENARIO_NAMES
            },
        }
    }


def perform_run(timesteps: int = TIMESTEPS, training_seed: int = TRAINING_SEED):
    """One benchmark run of the sweep: solves one scenario with the saved model of one reward variant."""
    with wb.init(
            job_type="benchmark",
            sync_tensorboard=False,
            monitor_gym=False,
            save_code=True,
    ) as run:
        log.info(f"run name: {run.name}, run id: {run.id}")

        experiment_params = wb.config
        log.info(f"experiment params: {pprint.pformat(experiment_params)}")

        variant = experiment_params["rl_variant"]
        setup = SETUP_BY_LAYER_ONE_INSTANCE[experiment_params["layer_one_instance"]]
        instances = SETUPS[setup]
        scenario = instances.SCENARIOS[experiment_params["scenario"]]
        # metrics of the run are additionally logged with this prefix, e.g. INSTANCE_TUE_2200_V1/SCENARIO_1/experience
        instance_prefix = benchmark_instance_prefix(instances.LAYER_ONE_INSTANCE_NAME, experiment_params["scenario"])

        args = training_args(variant, timesteps, training_seed)
        env_kwargs = train_rl.env_kwargs_from_args(args)
        path = model_path(variant, timesteps, training_seed)
        if not pathlib.Path(f"{path}.zip").exists():
            raise FileNotFoundError(f"no saved model for variant {variant}: {path}.zip")

        # the policy is deterministic; the seed is the one of the training
        random_seed = training_seed
        seed_everything(random_seed)

        run.config.update({
            "optimisation": args.optimisation,
            "random_seed": random_seed,
            "reward_fairness_signals": list(env_kwargs["reward_fairness_signals"]),
            "dense_fairness_signal": env_kwargs["dense_fairness_signal"],
            "setup": setup,
            "model_path": f"{path}.zip",
            "training_timesteps": timesteps,
            "training_seed": training_seed,
            # fingerprints to verify that runs used identical input data
            "layer_one_output_fingerprint": data_fingerprint(instances.LAYER_ONE_OUTPUT),
            "order_data_fingerprint": data_fingerprint(instances.ORDER_DATA),
            "scenario_fingerprint": data_fingerprint(scenario),
        } | environment_info())

        wb.log({
            "RESILIENCE_WEIGHT": env_kwargs["resilience_weight"],
            "PREFERENCE_WEIGHT": env_kwargs["preference_weight"],
            "EXPERIENCE_WEIGHT": env_kwargs["experience_weight"],
            "FAIRNESS_WEIGHT": env_kwargs["fairness_weight"],
            "scenario_seed": scenario["seed"],
        })

        model, vec_normalize, env_dims = load_model(path)
        env = PaddedWorkerAllocationEnv(scenario_fn=lambda _: (setup, scenario), env_kwargs=env_kwargs,
                                        episodes_per_instance=1, **env_dims)
        env.reset()  # builds the environment of the scenario (not part of the measured time)
        rollout = train_rl.deterministic_rollout(model, vec_normalize, env)
        elapsed = rollout["run_time"]

        inner_env = env.inner_env
        # KPIs, fairness signal of the reward (preference fairness only, as configured), fairness scores for
        # evaluation (not part of the reward) and slot statistics, as in the greedy and random experiments
        metrics = allocation_metrics(inner_env)
        allocations_dict = inner_env.get_worker_allocation(filter_no_workers_assigned=True)

        wb.log(with_instance_prefix(instance_prefix, {
            "run_time": float(elapsed),
            "time": float(elapsed),
            **metrics,
            "cumulative_reward": rollout["cumulative_reward"],
            "num_rl_steps": rollout["num_steps"],
        }))
        # identical fingerprints <=> identical worker allocations
        run.summary["allocation_fingerprint"] = data_fingerprint(allocations_dict)
        run.summary[f"{instance_prefix}/allocation_fingerprint"] = run.summary["allocation_fingerprint"]

        log.info(f"Allocations: \n{pprint.pformat(allocations_dict)}")
        log.info(f"KPIs: experience={metrics['experience']:.2f}, resilience={metrics['resilience']:.2f}, "
                 f"preference={metrics['preference']:.2f}, fairness={metrics['fairness']:.2f}, "
                 f"metrics={pprint.pformat(metrics)}")


def main() -> None:
    args = parse_args()

    if not args.skip_training:
        for variant in args.variants:
            path = model_path(variant, args.timesteps, args.seed)
            if pathlib.Path(f"{path}.zip").exists():
                log.warning(f"overwriting the saved model {path}.zip")
            log.info(f"training {variant} ({args.timesteps} timesteps, seed {args.seed}) ...")
            train_rl.train(training_args(variant, args.timesteps, args.seed, args.wandb_mode), model_path=path,
                           extra_config={"rl_variant": variant}, run_evaluation=False)
            log.info(f"model of {variant} saved to {path}.zip")

    for variant in args.variants:
        path = model_path(variant, args.timesteps, args.seed)
        if not pathlib.Path(f"{path}.zip").exists():
            raise FileNotFoundError(f"no saved model for variant {variant}: {path}.zip")

    sweep_config = make_sweep_config(args.variants)
    sweep_id = wb.sweep(sweep_config, project=WANDB_PROJECT, entity=WANDB_ENTITY)
    wb.agent(sweep_id, function=functools.partial(perform_run, timesteps=args.timesteps, training_seed=args.seed),
             count=len(args.variants) * len(SETUP_BY_LAYER_ONE_INSTANCE) * len(SCENARIO_NAMES),
             project=WANDB_PROJECT, entity=WANDB_ENTITY)


if __name__ == '__main__':
    main()
