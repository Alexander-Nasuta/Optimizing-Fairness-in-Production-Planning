# Layer Two Results

| Approach | Instance | Objective | n | Runtime [s] | Preference [%] | Experience [%] | Resilience [%] | Fairness pref. [%] | Fairness exp. [%] | Fairness res. [%] |
|---|---|---|---|---|---|---|---|---|---|---|
| Random | Tuesday | Balanced | 50 | 0.61 ± 0.04 | 47.0 ± 2.2 | 49.1 ± 2.6 | 50.4 ± 2.9 | 86.3 ± 2.4 | 81.1 ± 2.5 | 80.8 ± 2.8 |
| Greedy | Tuesday | Balanced | 5 | 0.64 ± 0.06 | 65.7 ± 3.0 | 68.2 ± 2.8 | 66.9 ± 3.3 | 87.8 ± 2.7 | 83.3 ± 1.6 | 83.7 ± 5.1 |
| Greedy | Tuesday | Preference | 5 | 0.63 ± 0.04 | 70.0 ± 2.9 | 62.7 ± 2.1 | 59.9 ± 4.4 | 89.2 ± 1.2 | 79.4 ± 2.2 | 75.3 ± 5.4 |
| Greedy | Tuesday | Experience | 5 | 0.63 ± 0.04 | 56.1 ± 2.7 | 76.5 ± 4.3 | 48.4 ± 3.3 | 83.4 ± 1.4 | 86.5 ± 4.4 | 78.6 ± 4.5 |
| Greedy | Tuesday | Resilience | 5 | 0.61 ± 0.04 | 54.2 ± 0.5 | 48.9 ± 4.6 | 78.1 ± 4.3 | 81.5 ± 4.6 | 79.0 ± 2.7 | 89.0 ± 1.8 |
| MCTS | Tuesday | Balanced | 50 | 24.29 ± 1.69 | 55.4 ± 2.5 | 57.4 ± 3.0 | 58.7 ± 2.9 | 87.8 ± 2.1 | 82.7 ± 3.3 | 81.4 ± 2.7 |
| RL | Tuesday | Balanced | 5 | 1.12 ± 0.10 | 46.7 ± 3.4 | 50.0 ± 1.6 | 48.6 ± 3.1 | 87.7 ± 2.2 | 83.0 ± 3.1 | 82.1 ± 2.4 |
| Random | Saturday | Balanced | 50 | 5.96 ± 0.33 | 46.8 ± 1.0 | 50.5 ± 1.3 | 51.1 ± 1.5 | 95.9 ± 0.8 | 94.5 ± 0.9 | 94.2 ± 1.2 |
| Greedy | Saturday | Balanced | 5 | 5.98 ± 0.40 | 67.2 ± 0.7 | 70.5 ± 0.8 | 67.5 ± 0.6 | 94.5 ± 1.2 | 95.1 ± 0.5 | 92.2 ± 2.3 |
| Greedy | Saturday | Preference | 5 | 5.96 ± 0.37 | 70.6 ± 0.8 | 64.9 ± 1.0 | 63.1 ± 1.0 | 96.6 ± 0.5 | 92.9 ± 1.4 | 87.9 ± 1.9 |
| Greedy | Saturday | Experience | 5 | 5.99 ± 0.38 | 57.8 ± 0.8 | 78.9 ± 0.6 | 51.2 ± 1.6 | 93.7 ± 0.9 | 96.3 ± 0.7 | 91.4 ± 1.4 |
| Greedy | Saturday | Resilience | 5 | 5.97 ± 0.33 | 55.2 ± 1.4 | 50.7 ± 2.3 | 78.2 ± 0.6 | 90.1 ± 1.0 | 91.8 ± 0.6 | 96.7 ± 0.8 |
| MCTS | Saturday | Balanced | 50 | 242.35 ± 23.56 | 56.9 ± 0.7 | 61.0 ± 1.3 | 59.8 ± 2.0 | 95.7 ± 0.9 | 93.8 ± 1.4 | 93.9 ± 1.5 |
| RL | Saturday | Balanced | 5 | 9.93 ± 0.64 | 45.6 ± 1.1 | 48.9 ± 2.0 | 50.3 ± 2.2 | 95.5 ± 0.8 | 94.0 ± 0.8 | 93.7 ± 1.2 |
| Random | Next Sat. | Balanced | 50 | 22.18 ± 0.88 | 46.7 ± 0.8 | 50.0 ± 1.0 | 49.6 ± 0.9 | 97.9 ± 0.5 | 97.1 ± 0.7 | 96.9 ± 0.5 |
| Greedy | Next Sat. | Balanced | 5 | 22.00 ± 0.86 | 66.3 ± 1.5 | 69.6 ± 1.5 | 67.6 ± 1.6 | 97.2 ± 0.4 | 97.7 ± 0.4 | 96.5 ± 0.7 |
| Greedy | Next Sat. | Preference | 5 | 22.09 ± 0.98 | 71.1 ± 1.8 | 64.0 ± 1.7 | 61.7 ± 1.3 | 98.2 ± 0.4 | 96.5 ± 0.6 | 90.2 ± 1.5 |
| Greedy | Next Sat. | Experience | 5 | 22.12 ± 0.92 | 57.7 ± 0.7 | 78.4 ± 1.9 | 49.2 ± 1.0 | 97.1 ± 0.7 | 98.5 ± 0.5 | 96.3 ± 0.5 |
| Greedy | Next Sat. | Resilience | 5 | 22.17 ± 0.91 | 55.4 ± 0.9 | 49.2 ± 0.6 | 78.2 ± 1.6 | 93.5 ± 1.4 | 96.0 ± 0.6 | 98.5 ± 0.3 |
| MCTS | Next Sat. | Balanced | 50 | 928.63 ± 58.88 | 56.5 ± 0.8 | 60.1 ± 1.1 | 58.5 ± 0.9 | 97.9 ± 0.4 | 97.0 ± 0.6 | 96.5 ± 0.7 |
| RL | Next Sat. | Balanced | 5 | 35.51 ± 1.39 | 47.7 ± 0.8 | 51.0 ± 0.4 | 50.6 ± 0.6 | 97.7 ± 0.4 | 96.8 ± 0.7 | 97.0 ± 0.3 |

## Notes

- Values are mean ± standard deviation over 5 scenarios per instance set (Random and MCTS: 10 seeds per scenario);
  n is the number of runs.
- Preference, experience, resilience: mean human-factor scores of the allocation. Fairness: S_fair = 1 - 4 sigma^2 of
  the per-worker means with respect to preference, experience and resilience.
- Objective: weights (w_pi, w_rho, w_xi, w_fair) of the reward: Balanced (1, 1, 1, 1), Preference (1, 0, 0, 1),
  Experience (0, 0, 1, 1), Resilience (0, 1, 0, 1). Random does not depend on the reward.
- Reward type: sparse (fairness term at the end of the episode). RL: balanced_sparse policy.
- Source: runs of the layer two experiments in the public W&B project querry/optimizing-fairness
  (https://forge.coreweave.com/wandb/querry/optimizing-fairness/); the statistical tests are computed by analysis/significance_tests.py.
- Identical to the layer two table of the paper. The deprecated_results.* files additionally contain the dense runs
  and Jain's fairness index.
