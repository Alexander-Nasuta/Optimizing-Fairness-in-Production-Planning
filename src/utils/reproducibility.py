import hashlib
import importlib.metadata
import json
import os
import platform
import random

import numpy as np

PACKAGES = ["numpy", "pandas", "ortools", "gymnasium", "torch", "stable-baselines3", "sb3-contrib", "gymcts", "wandb"]


def seed_everything(seed: int) -> None:
    """
    Seed all random number generators used in the experiments:
    Python's `random` (used by gymcts), numpy (used by the environment's random rollouts and stable-baselines3)
    and torch (used by stable-baselines3), if installed.
    """
    random.seed(seed)
    np.random.seed(seed)
    try:
        import torch
        torch.manual_seed(seed)
    except ImportError:
        pass


def data_fingerprint(data) -> str:
    """SHA-256 hash of json serialisable data, to verify that runs used identical input data."""
    serialised = json.dumps(data, sort_keys=True, default=str, ensure_ascii=False)
    return hashlib.sha256(serialised.encode("utf-8")).hexdigest()


def environment_info() -> dict:
    """Python, platform and package versions of the current environment."""
    info = {
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "processor": platform.processor(),
        "cpu_count": os.cpu_count(),
        "pythonhashseed": os.environ.get("PYTHONHASHSEED", "random"),
    }
    for package in PACKAGES:
        try:
            info[f"version_{package}"] = importlib.metadata.version(package)
        except importlib.metadata.PackageNotFoundError:
            info[f"version_{package}"] = "not installed"
    return info
