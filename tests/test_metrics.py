import pytest

from venuewatch.monitor.metrics import DeltaWindow, Registry, SampleWindow


def test_prometheus_text_format():
    registry = Registry()
    lost = registry.counter("lost_total", "Messages lost.", ("line",))
    gate = registry.gauge("gate_open", "Gate state.")
    latency = registry.histogram("latency_seconds", "Latency.", (0.001, 0.01))
    lost.inc(3, line="A")
    lost.inc(line="A")
    lost.inc(2, line="B")
    gate.set(1)
    for value in (0.0005, 0.001, 0.005, 0.5):
        latency.observe(value)
    assert registry.render() == (
        "# HELP gate_open Gate state.\n"
        "# TYPE gate_open gauge\n"
        "gate_open 1\n"
        "# HELP latency_seconds Latency.\n"
        "# TYPE latency_seconds histogram\n"
        'latency_seconds_bucket{le="0.001"} 2\n'
        'latency_seconds_bucket{le="0.01"} 3\n'
        'latency_seconds_bucket{le="+Inf"} 4\n'
        "latency_seconds_sum 0.5065\n"
        "latency_seconds_count 4\n"
        "# HELP lost_total Messages lost.\n"
        "# TYPE lost_total counter\n"
        'lost_total{line="A"} 4\n'
        'lost_total{line="B"} 2\n'
    )


def test_label_values_are_escaped():
    registry = Registry()
    alert = registry.gauge("alert", "Alerts.", ("detail",))
    alert.set(1, detail='say "hi"\\now\n')
    assert 'alert{detail="say \\"hi\\"\\\\now\\n"} 1' in registry.render()


def test_counters_only_go_up():
    counter = Registry().counter("c_total", "c")
    with pytest.raises(ValueError):
        counter.inc(-1)
    counter.set_total(10)
    counter.set_total(7)  # a mirrored source that went backwards is ignored
    assert counter.value() == 10


def test_label_names_are_checked():
    counter = Registry().counter("c_total", "c", ("line",))
    with pytest.raises(ValueError):
        counter.inc(line="A", extra="x")
    with pytest.raises(ValueError):
        counter.inc()


def test_duplicate_metric_names_are_refused():
    registry = Registry()
    registry.gauge("x", "x")
    with pytest.raises(ValueError):
        registry.counter("x", "x")


def test_histogram_buckets_must_increase():
    with pytest.raises(ValueError):
        Registry().histogram("h", "h", (0.1, 0.1))


def test_sample_window_quantiles_use_only_recent_samples():
    window = SampleWindow(window_s=10.0)
    assert window.quantile(0.0, 0.99) is None
    for index in range(100):
        window.add(float(index) / 10, float(index + 1))  # values 1..100 over 10 seconds
    assert window.quantile(9.9, 0.5) == 50
    assert window.quantile(9.9, 0.99) == 99
    assert window.quantile(9.9, 1.0) == 100
    # Five seconds later the first half has aged out.
    assert window.count(14.9) == 51
    assert window.quantile(14.9, 0.0) == 50
    assert window.quantile(100.0, 0.5) is None


def test_sample_window_is_bounded():
    window = SampleWindow(window_s=1000.0, max_samples=10)
    for index in range(50):
        window.add(float(index), float(index))
    assert window.count(50.0) == 10


def test_delta_window_reports_growth_over_the_window():
    window = DeltaWindow(window_s=3.0)
    assert window.update(0.0, 100) == 0
    assert window.update(1.0, 130) == 30
    assert window.update(2.0, 130) == 30
    assert window.update(3.0, 150) == 50
    # The burst at t=1 leaves the window a little after t=4.
    assert window.update(4.0, 150) == 20
    assert window.update(6.5, 150) == 0
