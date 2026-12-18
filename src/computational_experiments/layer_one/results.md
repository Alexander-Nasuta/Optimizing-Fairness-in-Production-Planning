| Instance | Objective | n | Makespan [min] | Tardiness [min] | Due-date adherence [min] | Optimal | Feasible | Runtime [min] |
|---|---|---|---|---|---|---|---|---|
| Tuesday | Makespan | 50 | 2400 ± 0 | 1231 ± 832 | 7838 ± 2077 | 50 | 0 | 0.01 ± 0.02 |
| Tuesday | Tardiness | 50 | 2400 ± 0 | 0 ± 0 | 5486 ± 1434 | 50 | 0 | 0.01 ± 0.01 |
| Tuesday | Balanced | 50 | 2400 ± 0 | 0 ± 0 | 5486 ± 1506 | 50 | 0 | 0.02 ± 0.01 |
| Tuesday | Due-date adherence | 50 | 3070 ± 163 | 1471 ± 451 | 2576 ± 683 | 27 | 23 | 1.59 ± 0.93 |
| Saturday | Makespan | 50 | 7200 ± 0 | 21571 ± 4594 | 70211 ± 9154 | 50 | 0 | 0.08 ± 0.02 |
| Saturday | Tardiness | 50 | 7200 ± 0 | 0 ± 0 | 17568 ± 3078 | 50 | 0 | 0.03 ± 0.00 |
| Saturday | Balanced | 50 | 7200 ± 0 | 0 ± 0 | 16934 ± 3315 | 50 | 0 | 0.09 ± 0.05 |
| Saturday | Due-date adherence | 50 | 8423 ± 162 | 3630 ± 672 | 6335 ± 919 | 0 | 50 | 3.88 ± 0.26 |
| Next Saturday | Makespan | 50 | 14400 ± 0 | 113098 ± 12930 | 260501 ± 25723 | 0 | 50 | 7.34 ± 0.31 |
| Next Saturday | Tardiness | 50 | 14400 ± 0 | 0 ± 0 | 32226 ± 4870 | 50 | 0 | 0.06 ± 0.01 |
| Next Saturday | Balanced | 50 | 14400 ± 0 | 0 ± 0 | 34968 ± 3420 | 0 | 50 | 8.42 ± 0.46 |
| Next Saturday | Due-date adherence | 50 | 15630 ± 192 | 7554 ± 1604 | 13494 ± 1786 | 0 | 50 | 5.47 ± 0.26 |

Notes

- Objectives: weights (makespan, tardiness, earliness): Makespan (1, 0, 0), Tardiness (0, 1, 0), Balanced (1, 1, 0), Due-date adherence (0, 1, 1).
- Units: makespan, tardiness and due-date adherence in minutes of solver time (minutes since Monday 06:00, weekends excluded; Tuesday 22:00 = 2400, Saturday 06:00 = 7200, next Saturday 06:00 = 14400). Tardiness is the total tardiness over all orders.
- Due-date adherence: total tardiness + total earliness.
- Optimal / Feasible: number of runs that CP-SAT proved optimal (status OPTIMAL) / that terminated with a feasible solution without optimality proof (status FEASIBLE). Every run found a feasible solution. Makespan and Balanced on next Saturday reach the known optimal makespan (14400) in every run, but the bound is not closed within the limits.
- Runtime: wall time of the solve. A run terminates at the time limit of 1200 s (20 min) or at the deterministic time limit of 1500, whichever comes first; FEASIBLE runs therefore stop well before 20 min.
- Source: runs of the layer one experiments (time limit 1200 s, deterministic time limit 1500) in the public W&B project querry/optimizing-fairness (https://forge.coreweave.com/wandb/querry/optimizing-fairness/). Earlier runs with a 600 s time limit and without the due-date adherence objective are excluded.
