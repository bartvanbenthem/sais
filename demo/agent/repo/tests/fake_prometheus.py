"""A Prometheus for tests: series with labels, and instant queries of the
form sum(<metric>{<label>="<value>"}) over them."""

import re

SELECTOR = re.compile(r'^sum\((\w+)\{(\w+)="([^"]*)"\}\)$')


class FakePrometheus:
    def __init__(self):
        self.series: list[tuple[str, dict[str, str], float]] = []
        self.queries: list[str] = []

    def add(self, metric: str, labels: dict[str, str], value: float) -> None:
        self.series.append((metric, labels, value))

    def query(self, promql: str) -> list[float]:
        self.queries.append(promql)
        match = SELECTOR.match(promql)
        if match is None:
            raise ValueError(f"FakePrometheus can't evaluate {promql!r}")
        metric, label, value = match.groups()
        found = [v for (m, labels, v) in self.series if m == metric and labels.get(label) == value]
        # sum() over no series is no series, as in Prometheus.
        return [sum(found)] if found else []
