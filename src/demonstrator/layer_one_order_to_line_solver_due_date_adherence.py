"""
Order-Line allocation (layer one) with due-date adherence.

Variant of `layer_one_order_to_line_solver.main` that additionally penalises early completion, so that jobs are
completed close to their due dates (just-in-time) instead of as early as possible:

    Z = w_c * C_max + w_tau * sum_g tau_g + w_E * sum_g E_g
    tau_g = max(0, e_g - d_g)     (tardiness)
    E_g   = max(0, d_g - e_g)     (earliness)

The default weights (w_c = 0, w_tau = 1, w_E = 1) minimise the total deviation from the due dates. Input (order list),
output (gantt data in solver time) and solver options are the same as in `layer_one_order_to_line_solver.main`.

This variant is used for the Due-date adherence objective in the computational experiments
(`computational_experiments/layer_one`).
"""
import collections
import pprint
from typing import List, Any

import pandas as pd
from ortools.sat.python import cp_model

from demonstrator.layer_one_order_to_line_solver import SolutionPrinter, EXAMPLE_ORDER_LINE_INSTANCE
from utils.logger import log

from jsp_vis.console import gantt_chart_console


def main(makespan_weight: int = 0, tardiness_weight: int = 1, earliness_weight: int = 1,
         order_list: List[Any] = None, callback=None, verbose=2,
         solver_info: dict | None = None, time_limit: float | None = None,
         random_seed: int | None = None, deterministic: bool = False,
         deterministic_time_limit: float | None = None) -> list[dict]:
    """
    Solve the Order-Line allocation problem with the due-date adherence objective.
    The options are the same as in `layer_one_order_to_line_solver.main`. `solver_info` additionally contains the
    makespan, total tardiness and total earliness of the returned solution.
    """
    log.info(f"makespan_weight: {makespan_weight}, tardiness_weight: {tardiness_weight}, "
             f"earliness_weight: {earliness_weight}")

    model = cp_model.CpModel()

    orders = order_list

    # horizon: sum of the longest alternative of each order. Jobs may be delayed towards their due dates, so the
    # horizon must also cover the latest due date.
    horizon = max(
        sum(max((task_tuple[0] for task_tuple in order_alternatives_list), default=0) for order_alternatives_list in orders),
        max(task_tuple[3] for order_alternatives_list in orders for task_tuple in order_alternatives_list),
    )
    log.debug(f"Horizon = {horizon}")

    intervals_per_resources = collections.defaultdict(list)
    starts_order = {}  # indexed by (order_idx).
    order_ends = {}  # indexed by (order_idx).
    tardiness = {}  # indexed by (order_idx).
    earliness = {}  # indexed by (order_idx).
    presences = {}  # indexed by (order_idx, line_id).

    priority_starts = []
    non_priority_starts = []

    for order_idx, order in enumerate(orders):
        order_start = model.new_int_var(0, horizon, f"order_{order_idx}_start")
        order_end = model.new_int_var(0, horizon, f"order_{order_idx}_end")
        starts_order[order_idx] = order_start
        order_ends[order_idx] = order_end

        if order[0][2] == 1:  # index 2 is the priority
            priority_starts.append(order_start)
        else:
            non_priority_starts.append(order_start)

        # all alternatives of an order share the same due date
        due_date = order[0][3]
        order_tardiness = model.new_int_var(0, horizon, f"order_{order_idx}_tardiness")
        order_earliness = model.new_int_var(0, horizon, f"order_{order_idx}_earliness")
        model.add_max_equality(order_tardiness, [0, order_end - due_date])
        model.add_max_equality(order_earliness, [0, due_date - order_end])
        tardiness[order_idx] = order_tardiness
        earliness[order_idx] = order_earliness

        order_line_allocation_presences = []
        for alternative in order:
            _duration, _line_id, _priority, _due_date = alternative

            suffix_str = f"order_{order_idx}_line_{_line_id}"
            alt_presence = model.new_bool_var(f"presence_{suffix_str}")
            alt_start = model.new_int_var(0, horizon, f"start_{suffix_str}")
            alt_end = model.new_int_var(0, horizon, f"end_{suffix_str}")
            alt_interval = model.new_optional_interval_var(
                alt_start, _duration, alt_end, alt_presence, f"interval_{suffix_str}"
            )

            # the start and end of the order are the start and end of the selected alternative
            model.add(order_start == alt_start).only_enforce_if(alt_presence)
            model.add(order_end == alt_end).only_enforce_if(alt_presence)

            intervals_per_resources[_line_id].append(alt_interval)
            presences[(order_idx, _line_id)] = alt_presence
            order_line_allocation_presences.append(alt_presence)

        # exactly one alternative (line) is selected per order
        model.add_exactly_one(order_line_allocation_presences)

    # a line can only process one order at a time
    for line_id, line_intervals in intervals_per_resources.items():
        model.add_no_overlap(line_intervals)

    # priority orders start before non-priority orders
    for priority_start in priority_starts:
        for non_priority_start in non_priority_starts:
            model.add(priority_start <= non_priority_start)

    makespan = model.new_int_var(0, horizon, "makespan")
    model.add_max_equality(makespan, list(order_ends.values()))

    total_tardiness = model.new_int_var(0, horizon * len(orders), "total_tardiness")
    model.add(total_tardiness == sum(tardiness.values()))

    total_earliness = model.new_int_var(0, horizon * len(orders), "total_earliness")
    model.add(total_earliness == sum(earliness.values()))

    objective_var = model.new_int_var(0, (makespan_weight + tardiness_weight + earliness_weight) * horizon * len(orders),
                                      "objective")
    model.add(objective_var == makespan_weight * makespan + tardiness_weight * total_tardiness
              + earliness_weight * total_earliness)
    log.info(f"Cost function: cost = {makespan_weight} * makespan + {tardiness_weight} * total_tardiness "
             f"+ {earliness_weight} * total_earliness")

    model.minimize(objective_var)

    solver = cp_model.CpSolver()
    if time_limit is not None:
        solver.parameters.max_time_in_seconds = time_limit
    if deterministic_time_limit is not None:
        solver.parameters.max_deterministic_time = deterministic_time_limit
    if random_seed is not None:
        solver.parameters.random_seed = random_seed
    if deterministic:
        solver.parameters.interleave_search = True
    cb = SolutionPrinter() if callback is None else callback
    # give callbacks that want to track the objective components access to the variables
    if hasattr(cb, "set_objective_variables"):
        cb.set_objective_variables(makespan=makespan, total_tardiness=total_tardiness)
    if hasattr(cb, "set_earliness_variable"):
        cb.set_earliness_variable(total_earliness=total_earliness)
    status = solver.solve(model, cb)

    is_feasible = status in (cp_model.OPTIMAL, cp_model.FEASIBLE)
    if solver_info is not None:
        solver_info.update({
            "status": solver.status_name(status),
            "is_optimal": status == cp_model.OPTIMAL,
            "is_feasible": is_feasible,
            "objective": solver.objective_value,
            "best_objective_bound": solver.best_objective_bound,
            "wall_time": solver.wall_time,
            "deterministic_time": solver.response_proto.deterministic_time,
            "num_branches": solver.num_branches,
            "num_conflicts": solver.num_conflicts,
            "random_seed": solver.parameters.random_seed,
            "deterministic": solver.parameters.interleave_search,
            "num_workers": solver.parameters.num_workers,
        } | ({
            "makespan": solver.value(makespan),
            "total_tardiness": solver.value(total_tardiness),
            "total_earliness": solver.value(total_earliness),
        } if is_feasible else {}))

    if not is_feasible:
        log.warning(f"no feasible solution found (status: {solver.status_name(status)})")
        return []

    if verbose > 0:
        log.info(f"""
Solution is optimal: {status == cp_model.OPTIMAL}

Makespan: {solver.value(makespan)} minutes
Total Tardiness: {solver.value(total_tardiness)} minutes (sum of all tardiness values of the orders)
Total Earliness: {solver.value(total_earliness)} minutes (sum of all earliness values of the orders)
Cost: {solver.value(objective_var)}
    """)

    gantt_data = []
    for order_idx, order_alternatives_list in enumerate(orders):
        line_idx = next(
            line_id for _, line_id, *_ in order_alternatives_list if solver.value(presences[(order_idx, line_id)])
        )
        gantt_data.append({
            'Task': order_idx,
            'Start': solver.value(starts_order[order_idx]),
            'Finish': solver.value(order_ends[order_idx]),
            'Resource': line_idx
        })

    return gantt_data


if __name__ == '__main__':
    solution_dict = main(order_list=EXAMPLE_ORDER_LINE_INSTANCE)
    dict_for_gantt = [
        elem | {
            'Resource': f'Line {elem["Resource"]}'
        } for elem in solution_dict
    ]
    print(pprint.pformat(dict_for_gantt))
    gantt_chart_console(pd.DataFrame(dict_for_gantt), n_machines=3, resource_naming='Line')
