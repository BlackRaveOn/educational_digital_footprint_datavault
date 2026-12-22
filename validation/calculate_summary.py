#!/usr/bin/env python3
"""Recalculate article v5, Table 8 and equations (3)–(6), from summary CSVs.

No database, original educational records, SQL execution or new measurements.
Output is a calculation based on the reported timings, not a benchmark log.
"""

import argparse
import csv
import json
from decimal import Decimal, ROUND_FLOOR, ROUND_HALF_UP
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
QUERY_IDS = tuple(f"Q{i:02d}" for i in range(1, 10))
STAGES = {
    ("data_vault", "load_historical_layer"),
    ("data_vault", "build_data_marts"),
    ("normalized", "load_normalized_tables"),
}
MS_PER_SECOND = Decimal(1000)


def decimal_number(value, name, *, positive=False):
    """Reject nonfinite or invalid timing values."""
    number = Decimal(value)
    if not number.is_finite() or number < 0 or (positive and number == 0):
        raise ValueError(f"Invalid {name}: {value!r}")
    return number


def rounded(value, digits):
    return float(value.quantize(Decimal(1).scaleb(-digits), rounding=ROUND_HALF_UP))


def read_timings():
    timings = {}
    with (RESULTS / "benchmark_summary.csv").open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            query = row["query_id"]
            if query not in QUERY_IDS or query in timings:
                raise ValueError(f"Unexpected or duplicate query ID: {query}")
            timings[query] = (
                decimal_number(row["data_vault_ms"], "data_vault_ms", positive=True),
                decimal_number(row["normalized_ms"], "normalized_ms", positive=True),
            )
    if set(timings) != set(QUERY_IDS):
        raise ValueError("Exactly Q01–Q09 must be present in benchmark_summary.csv")
    return timings


def read_preparation():
    stages = {}
    with (RESULTS / "preparation_summary.csv").open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            key = row["configuration"], row["stage"]
            if key not in STAGES or key in stages:
                raise ValueError(f"Unexpected or duplicate preparation stage: {key}")
            stages[key] = decimal_number(row["mean_seconds"], "mean_seconds")
    if set(stages) != STAGES:
        raise ValueError("All three preparation stages are required")
    return tuple(sum(value for (variant, _), value in stages.items() if variant == configuration)
                 for configuration in ("data_vault", "normalized"))


def costs(timings, preparation, counts):
    """Equations (3), (4) and (6), with arbitrary nonnegative query counts."""
    return tuple(preparation[i] + sum(timings[q][i] * counts[q] for q in QUERY_IDS) / MS_PER_SECOND
                 for i in range(2))


def cost_record(timings, preparation, counts):
    dv, norm = costs(timings, preparation, counts)
    return {
        "query_count": sum(counts.values()),
        "data_vault_seconds": rounded(dv, 6),
        "normalized_seconds": rounded(norm, 6),
        "saving_data_vault_seconds": rounded(norm - dv, 6),
        "lower_calculated_cost": "data_vault" if dv < norm else "normalized" if norm < dv else "equal",
    }


def calculate(timings, preparation):
    dv_total, norm_total = (sum(timings[q][i] for q in QUERY_IDS) for i in range(2))
    dv_cycle, norm_cycle = dv_total / MS_PER_SECOND, norm_total / MS_PER_SECOND
    extra_prep = preparation[0] - preparation[1]
    cycle_saving = norm_cycle - dv_cycle
    # The paper reports a positive extra preparation cost and a positive cycle saving.
    if extra_prep < 0 or cycle_saving <= 0:
        raise ValueError("Reported break-even model requires nonnegative extra preparation and positive cycle saving")
    threshold = extra_prep / cycle_saving
    first_cycle = int(threshold.to_integral_value(rounding=ROUND_FLOOR)) + 1
    last_three_saving = sum(timings[q][1] - timings[q][0] for q in QUERY_IDS[-3:]) / MS_PER_SECOND
    report = {
        "purpose": "calculation from article v5 summary values; not a new experiment",
        "source": ["results/benchmark_summary.csv", "results/preparation_summary.csv"],
        "query_timings": [
            {"query_id": q, "data_vault_ms": float(timings[q][0]), "normalized_ms": float(timings[q][1]),
             "ratio_normalized_to_data_vault": rounded(timings[q][1] / timings[q][0], 6),
             "ratio_as_in_table_8": rounded(timings[q][1] / timings[q][0], 1)}
            for q in QUERY_IDS
        ],
        "mean_ms": {"data_vault": rounded(dv_total / len(QUERY_IDS), 6),
                    "normalized": rounded(norm_total / len(QUERY_IDS), 6)},
        "mean_ms_as_in_table_8": {"data_vault": rounded(dv_total / len(QUERY_IDS), 0),
                                  "normalized": rounded(norm_total / len(QUERY_IDS), 0)},
        "ratio_of_means": rounded(norm_total / dv_total, 6),
        "ratio_of_means_as_in_table_8": rounded(norm_total / dv_total, 1),
        "preparation_seconds": {"data_vault": float(preparation[0]), "normalized": float(preparation[1])},
        "full_cycle_seconds": {"data_vault": float(dv_cycle), "normalized": float(norm_cycle)},
        "extra_preparation_seconds": float(extra_prep),
        "saving_per_cycle_seconds": float(cycle_saving),
        "strict_threshold_cycles": rounded(threshold, 8),
        "first_full_cycle_with_positive_saving": first_cycle,
        "before_first_positive_cycle": {"cycles": first_cycle - 1,
            **cost_record(timings, preparation, dict.fromkeys(QUERY_IDS, first_cycle - 1))},
        "first_positive_cycle": {"cycles": first_cycle,
            **cost_record(timings, preparation, dict.fromkeys(QUERY_IDS, first_cycle))},
        "Q07_Q09_saving_seconds": float(last_three_saving),
        "Q07_Q09_share_of_cycle_saving_percent": rounded(last_three_saving / cycle_saving * 100, 1),
    }
    return report


def parse_counts(arguments):
    counts = dict.fromkeys(QUERY_IDS, 0)
    seen = set()
    for argument in arguments:
        query, separator, value = argument.partition("=")
        if not separator or query not in counts or query in seen or not value.isascii() or not value.isdigit():
            raise ValueError(f"Expected a distinct Q01–Q09=nonnegative_integer, got {argument!r}")
        counts[query] = int(value)
        seen.add(query)
    return counts


def write_curve(path, timings, preparation):
    # Exclusive creation prevents accidental replacement of existing files/protocols.
    with path.open("x", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(["full_cycles", "data_vault_seconds", "normalized_seconds"])
        for n in range(21):
            dv, norm = costs(timings, preparation, dict.fromkeys(QUERY_IDS, n))
            writer.writerow([n, f"{dv:.3f}", f"{norm:.3f}"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--curve-output", type=Path, help="New CSV file with 21 points for Figure 3 (N=0..20)")
    parser.add_argument("--counts", nargs="+", metavar="Q01=5", help="Query counts for equation (6); unspecified types are zero")
    args = parser.parse_args()
    try:
        timings, preparation = read_timings(), read_preparation()
        report = calculate(timings, preparation)
        if args.counts is not None:
            counts = parse_counts(args.counts)
            report["custom_counts"] = {"counts": counts, **cost_record(timings, preparation, counts)}
        if args.curve_output is not None:
            write_curve(args.curve_output, timings, preparation)
            report["curve_output"] = str(args.curve_output)
    except (OSError, ValueError, KeyError, ArithmeticError) as error:
        parser.error(str(error))
    print(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
