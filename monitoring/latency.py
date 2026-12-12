"""Mergeable latency histograms.

The Silver writer records, for every committed micro-batch, a histogram of
``commit_time - produced_time`` per event in fixed-width buckets (default 10 ms).
Histograms from many batches merge by addition, so exact percentiles (to bucket
resolution) can be computed over any time range without storing per-event latencies.
Percentiles report the *upper* edge of the bucket, i.e. they never understate latency.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

Histogram = dict[int, int]


def normalize_histogram(raw: Mapping[str | int, int]) -> Histogram:
    return {int(bucket): int(count) for bucket, count in raw.items() if int(count) > 0}


def merge_histograms(histograms: Iterable[Mapping[str | int, int]]) -> Histogram:
    merged: Histogram = {}
    for histogram in histograms:
        for bucket, count in normalize_histogram(histogram).items():
            merged[bucket] = merged.get(bucket, 0) + count
    return merged


def histogram_count(histogram: Mapping[int, int]) -> int:
    return sum(histogram.values())


def percentile(histogram: Mapping[int, int], q: float, bucket_ms: int) -> float | None:
    """q-th percentile (0 < q <= 100) in milliseconds, upper bucket edge."""
    if not 0 < q <= 100:
        raise ValueError("q must be within (0, 100]")
    total = histogram_count(histogram)
    if total == 0:
        return None
    rank = q / 100.0 * total
    cumulative = 0
    for bucket in sorted(histogram):
        cumulative += histogram[bucket]
        if cumulative >= rank:
            return float((bucket + 1) * bucket_ms)
    return float((max(histogram) + 1) * bucket_ms)


def summarize(histogram: Mapping[int, int], bucket_ms: int) -> dict[str, float | int | None]:
    total = histogram_count(histogram)
    mean = None
    if total:
        mean = sum((b + 0.5) * bucket_ms * c for b, c in histogram.items()) / total
    return {
        "count": total,
        "p50_ms": percentile(histogram, 50, bucket_ms) if total else None,
        "p95_ms": percentile(histogram, 95, bucket_ms) if total else None,
        "p99_ms": percentile(histogram, 99, bucket_ms) if total else None,
        "max_ms": float((max(histogram) + 1) * bucket_ms) if total else None,
        "mean_ms": round(mean, 1) if mean is not None else None,
    }


def latency_histogram(
    produced_buckets: dict[int, int], commit_ms: int, bucket_ms: int
) -> dict[int, int]:
    """Convert counts per absolute ``produced_time`` bucket into latency buckets.

    ``produced_buckets`` maps ``floor(produced_ms / bucket_ms)`` to an event count. Events
    of a bucket starting at ``b`` have a true latency in ``(commit - b - bucket, commit - b]``;
    they are recorded in the bucket of the upper bound, so the histogram never understates
    latency and overstates it by at most one bucket.
    """
    histogram: dict[int, int] = {}
    for produced_bucket, count in produced_buckets.items():
        key = max(commit_ms - produced_bucket * bucket_ms, 0) // bucket_ms
        histogram[key] = histogram.get(key, 0) + count
    return histogram
