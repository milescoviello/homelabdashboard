"""Metric sums and counts per time bucket, from samples or from rollups."""

from fleet_metrics import _flatten_metrics

Totals = dict[int, dict[str, list[float]]]


def add_sample(totals: Totals, ts: int, bucket: int, payload: dict) -> None:
    metrics = totals.setdefault(ts - ts % bucket, {})
    for key, value in _flatten_metrics(payload):
        total = metrics.setdefault(key, [0.0, 0])
        total[0] += value
        total[1] += 1


def add_rollup(totals: Totals, ts: int, bucket: int, rolled: dict[str, list[float]]) -> None:
    metrics = totals.setdefault(ts - ts % bucket, {})
    for key, (value_sum, count) in rolled.items():
        total = metrics.setdefault(key, [0.0, 0])
        total[0] += value_sum
        total[1] += count


def means(totals: Totals, metric: str | None = None) -> tuple[list[str], list[dict]]:
    keys = sorted({key for metrics in totals.values() for key in metrics
                   if not metric or key == metric or key.startswith(metric + ".")})
    points = []
    for ts in sorted(totals):
        metrics = totals[ts]
        points.append({"ts": ts, **{k: round(metrics[k][0] / metrics[k][1], 3) if k in metrics else None for k in keys}})
    return keys, points
