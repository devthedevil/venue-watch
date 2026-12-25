"""A small metrics registry with Prometheus text output.

Only what the monitor needs: counters, gauges and fixed-bucket histograms,
each with optional labels, plus two sliding-window helpers used by alerts.
There is no dependency on a client library, so the agent stays a single
standard-library process.
"""

from __future__ import annotations

import bisect
import math
from collections import deque
from collections.abc import Iterable

LabelValues = tuple[str, ...]


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _format_labels(names: tuple[str, ...], values: LabelValues, extra: str = "") -> str:
    pairs = [f'{name}="{_escape(value)}"' for name, value in zip(names, values, strict=True)]
    if extra:
        pairs.append(extra)
    return "{" + ",".join(pairs) + "}" if pairs else ""


def _format_number(value: float) -> str:
    if math.isinf(value):
        return "+Inf" if value > 0 else "-Inf"
    if value == int(value) and abs(value) < 1e15:
        return str(int(value))
    return repr(float(value))


class _Metric:
    kind = ""

    def __init__(self, name: str, help_text: str, labels: tuple[str, ...] = ()) -> None:
        self.name = name
        self.help = help_text
        self.label_names = labels

    def _key(self, labels: dict[str, str]) -> LabelValues:
        if set(labels) != set(self.label_names):
            raise ValueError(f"{self.name} expects labels {self.label_names}, got {tuple(labels)}")
        return tuple(str(labels[name]) for name in self.label_names)

    def render(self) -> Iterable[str]:
        raise NotImplementedError


class Counter(_Metric):
    kind = "counter"

    def __init__(self, name: str, help_text: str, labels: tuple[str, ...] = ()) -> None:
        super().__init__(name, help_text, labels)
        self._values: dict[LabelValues, float] = {}

    def inc(self, amount: float = 1.0, **labels: str) -> None:
        if amount < 0:
            raise ValueError("a counter can only go up")
        key = self._key(labels)
        self._values[key] = self._values.get(key, 0.0) + amount

    def set_total(self, total: float, **labels: str) -> None:
        """Mirror a counter kept elsewhere, such as a kernel statistic."""
        key = self._key(labels)
        self._values[key] = max(total, self._values.get(key, 0.0))

    def value(self, **labels: str) -> float:
        return self._values.get(self._key(labels), 0.0)

    def render(self) -> Iterable[str]:
        for key in sorted(self._values):
            labels = _format_labels(self.label_names, key)
            yield f"{self.name}{labels} {_format_number(self._values[key])}"


class Gauge(_Metric):
    kind = "gauge"

    def __init__(self, name: str, help_text: str, labels: tuple[str, ...] = ()) -> None:
        super().__init__(name, help_text, labels)
        self._values: dict[LabelValues, float] = {}

    def set(self, value: float, **labels: str) -> None:
        self._values[self._key(labels)] = float(value)

    def value(self, **labels: str) -> float:
        return self._values.get(self._key(labels), 0.0)

    def render(self) -> Iterable[str]:
        for key in sorted(self._values):
            labels = _format_labels(self.label_names, key)
            yield f"{self.name}{labels} {_format_number(self._values[key])}"


class Histogram(_Metric):
    kind = "histogram"

    def __init__(
        self,
        name: str,
        help_text: str,
        buckets: tuple[float, ...],
        labels: tuple[str, ...] = (),
    ) -> None:
        super().__init__(name, help_text, labels)
        if list(buckets) != sorted(set(buckets)) or not buckets:
            raise ValueError("buckets must be a non-empty, strictly increasing sequence")
        self._bounds = tuple(buckets)
        self._counts: dict[LabelValues, list[int]] = {}
        self._sums: dict[LabelValues, float] = {}

    def observe(self, value: float, **labels: str) -> None:
        key = self._key(labels)
        counts = self._counts.get(key)
        if counts is None:
            counts = self._counts[key] = [0] * (len(self._bounds) + 1)
            self._sums[key] = 0.0
        counts[bisect.bisect_left(self._bounds, value)] += 1
        self._sums[key] += value

    def count(self, **labels: str) -> int:
        return sum(self._counts.get(self._key(labels), ()))

    def render(self) -> Iterable[str]:
        for key in sorted(self._counts):
            running = 0
            for bound, count in zip(self._bounds, self._counts[key], strict=False):
                running += count
                le = f'le="{_format_number(bound)}"'
                labels = _format_labels(self.label_names, key, le)
                yield f"{self.name}_bucket{labels} {running}"
            running += self._counts[key][-1]
            labels = _format_labels(self.label_names, key, 'le="+Inf"')
            yield f"{self.name}_bucket{labels} {running}"
            plain = _format_labels(self.label_names, key)
            yield f"{self.name}_sum{plain} {_format_number(self._sums[key])}"
            yield f"{self.name}_count{plain} {running}"


class Registry:
    def __init__(self) -> None:
        self._metrics: dict[str, _Metric] = {}

    def _register(self, metric: _Metric) -> None:
        if metric.name in self._metrics:
            raise ValueError(f"metric {metric.name} is already registered")
        self._metrics[metric.name] = metric

    def counter(self, name: str, help_text: str, labels: tuple[str, ...] = ()) -> Counter:
        metric = Counter(name, help_text, labels)
        self._register(metric)
        return metric

    def gauge(self, name: str, help_text: str, labels: tuple[str, ...] = ()) -> Gauge:
        metric = Gauge(name, help_text, labels)
        self._register(metric)
        return metric

    def histogram(
        self, name: str, help_text: str, buckets: tuple[float, ...], labels: tuple[str, ...] = ()
    ) -> Histogram:
        metric = Histogram(name, help_text, buckets, labels)
        self._register(metric)
        return metric

    def render(self) -> str:
        """Prometheus text exposition format, version 0.0.4."""
        lines: list[str] = []
        for name in sorted(self._metrics):
            metric = self._metrics[name]
            lines.append(f"# HELP {name} {_escape(metric.help)}")
            lines.append(f"# TYPE {name} {metric.kind}")
            lines.extend(metric.render())
        return "\n".join(lines) + "\n"


class SampleWindow:
    """Recent observations within a time window, for percentiles.

    Alerts need "p99 over the last few seconds", which a cumulative histogram
    cannot answer. This keeps the raw samples for the window, bounded in count
    so a burst cannot grow memory without limit.
    """

    def __init__(self, window_s: float, max_samples: int = 20_000) -> None:
        self._window = window_s
        self._samples: deque[tuple[float, float]] = deque(maxlen=max_samples)

    def add(self, now: float, value: float) -> None:
        self._samples.append((now, value))

    def _trim(self, now: float) -> None:
        cutoff = now - self._window
        while self._samples and self._samples[0][0] < cutoff:
            self._samples.popleft()

    def count(self, now: float) -> int:
        self._trim(now)
        return len(self._samples)

    def quantile(self, now: float, q: float) -> float | None:
        """Nearest-rank quantile of the samples in the window, or None if empty."""
        if not 0 <= q <= 1:
            raise ValueError("quantile must be between 0 and 1")
        self._trim(now)
        if not self._samples:
            return None
        ordered = sorted(value for _, value in self._samples)
        rank = max(1, math.ceil(q * len(ordered)))
        return ordered[rank - 1]


class DeltaWindow:
    """How much a monotonic counter grew over the last `window_s` seconds."""

    def __init__(self, window_s: float) -> None:
        self._window = window_s
        self._points: deque[tuple[float, float]] = deque()

    def update(self, now: float, total: float) -> float:
        self._points.append((now, total))
        cutoff = now - self._window
        # Keep one point at or before the cutoff as the baseline.
        while len(self._points) > 1 and self._points[1][0] <= cutoff:
            self._points.popleft()
        return total - self._points[0][1]
