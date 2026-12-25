"""Command line entry point.

venuewatch exchange            run the simulated exchange
venuewatch monitor             run the monitoring agent
venuewatch inject CMD k=v ...  inject a fault into a running exchange
venuewatch status              show a running monitor's view of the venue
venuewatch report EVENTS       turn an event log into an incident report
venuewatch scenario NAME|all   run scripted fault scenarios end to end
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import signal
import sys
from pathlib import Path
from typing import Any

from venuewatch import __version__, report, scenarios
from venuewatch.config import Config, ConfigError, load
from venuewatch.monitor.agent import Agent
from venuewatch.monitor.events import EventLog, read_events
from venuewatch.monitor.httpd import HttpServer
from venuewatch.sim import exchange as exchange_sim

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_USAGE = 2


def _load_config(args: argparse.Namespace) -> Config:
    if getattr(args, "config", None):
        return load(args.config)
    if getattr(args, "profile", "default") == "demo":
        return scenarios.demo_config()
    return load(None)


def _add_config_options(parser: argparse.ArgumentParser) -> None:
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--config", metavar="FILE", help="TOML configuration file")
    group.add_argument(
        "--profile",
        choices=("default", "demo"),
        default="default",
        help="built-in settings: 'default' uses one-second heartbeats, 'demo' uses fast timers",
    )


async def _run_until_signal(main: Any) -> None:
    """Run a coroutine until it ends or the process gets SIGINT or SIGTERM."""
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(signum, stop.set)
    task = asyncio.ensure_future(main)
    waiter = asyncio.ensure_future(stop.wait())
    await asyncio.wait({task, waiter}, return_when=asyncio.FIRST_COMPLETED)
    waiter.cancel()
    if not task.done():
        task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


def cmd_exchange(args: argparse.Namespace) -> int:
    config = _load_config(args)
    asyncio.run(_run_until_signal(exchange_sim.run(config)))
    return EXIT_OK


async def _monitor(config: Config, event_log: str) -> None:
    log = logging.getLogger("venuewatch.monitor")
    events = EventLog(event_log)
    agent = Agent(config, events)
    http = HttpServer(
        config.monitor.http, agent.registry.render, lambda: agent.status, lambda: agent.gate_open
    )
    printed = 0
    try:
        await http.start()
        await agent.start()
        log.info(
            "monitor up: http://%s:%d/status, events in %s", config.monitor.http.host, http.port, event_log
        )
        while True:
            await asyncio.sleep(0.2)
            # Mirror warnings and above to the console as they happen.
            for event in events.events[printed:]:
                if event.severity != "info" or event.kind.startswith(("gate.", "incident.")):
                    log.log(
                        logging.WARNING if event.severity != "info" else logging.INFO,
                        "%s: %s",
                        event.kind,
                        event.message,
                    )
            printed = len(events.events)
    finally:
        await agent.stop()
        await http.stop()
        events.close()


def cmd_monitor(args: argparse.Namespace) -> int:
    config = _load_config(args)
    event_log = args.event_log or config.monitor.event_log
    asyncio.run(_run_until_signal(_monitor(config, event_log)))
    return EXIT_OK


def _parse_value(text: str) -> Any:
    for convert in (int, float):
        try:
            return convert(text)
        except ValueError:
            continue
    return text


def cmd_inject(args: argparse.Namespace) -> int:
    config = _load_config(args)
    request: dict[str, Any] = {"cmd": args.command}
    for pair in args.arguments:
        key, sep, value = pair.partition("=")
        if not sep or not key:
            print(f"error: expected key=value, got {pair!r}", file=sys.stderr)
            return EXIT_USAGE
        request[key] = _parse_value(value)
    control = config.exchange.control
    try:
        result = asyncio.run(exchange_sim.send_command(control.host, control.port, request))
    except exchange_sim.CommandError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except (TimeoutError, OSError) as exc:
        print(f"error: cannot reach the exchange control port at {control}: {exc}", file=sys.stderr)
        return EXIT_FAILED
    if args.json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        print(f"ok: {args.command}  active faults: {json.dumps(result['faults'], sort_keys=True)}")
    return EXIT_OK


async def _http_get(host: str, port: int, path: str) -> tuple[int, str]:
    reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), 3.0)
    try:
        writer.write(f"GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n".encode())
        await writer.drain()
        raw = await asyncio.wait_for(reader.read(-1), 5.0)
    finally:
        writer.close()
    head, _, body = raw.partition(b"\r\n\r\n")
    status_line = head.split(b"\r\n", 1)[0].split()
    code = int(status_line[1]) if len(status_line) > 1 else 0
    return code, body.decode("utf-8", "replace")


def format_status(status: dict[str, Any]) -> str:
    """Render the monitor's snapshot as a compact terminal view."""
    if not status:
        return "monitor is starting; no snapshot yet"
    gate = status["gate"]
    feed = status["feed"]
    session = status["session"]
    orders = status["orders"]
    lines = []
    gate_text = "OPEN" if gate["open"] else "CLOSED (" + ", ".join(gate["closed_reasons"]) + ")"
    lines.append(f"order flow  {gate_text}")
    tcp = session.get("tcp")
    tcp_text = f"rtt {tcp['rtt_us']} us, retransmits {tcp['total_retrans']}" if tcp else "no connection"
    lines.append(
        f"session     {session['state']}, next sequence {session['next_sequence']}, "
        f"{session['disconnects']} disconnects, {tcp_text}"
    )
    p50, p99 = orders["ack_p50_ms"], orders["ack_p99_ms"]
    latency = "no samples" if p99 is None else f"ack p50 {p50:.2f} ms, p99 {p99:.2f} ms"
    lines.append(
        f"orders      {orders['sent']} sent, {orders['acked']} acked, "
        f"{orders['replayed']} replayed, {orders['held']} held; {latency}"
    )
    lines.append(
        f"feed        next sequence {feed['next_sequence']}, {feed['delivered']} delivered; "
        f"gap messages: {feed['filled_by_other_line']} filled by other line, "
        f"{feed['recovered_by_retransmit']} retransmitted, {feed['unrecovered']} unrecovered"
    )
    header = (
        f"  {'line':<5}{'group':<22}{'messages':>10}{'lost':>8}{'behind':>8}"
        f"{'kernel drops':>14}{'silent':>9}  joined"
    )
    lines.append(header)
    for name, line in feed["lines"].items():
        joined = {True: "yes", False: "NO", None: "unknown"}[line["group_joined"]]
        lines.append(
            f"  {name:<5}{line['group']:<22}{line['messages']:>10}{line['lost_messages']:>8}"
            f"{line['behind_messages']:>8}{line['kernel_drops']:>14}{line['silent_s']:>8.2f}s  {joined}"
        )
    alerts = status["alerts"]
    if alerts:
        lines.append("alerts")
        for name, alert in alerts.items():
            lines.append(f"  [{alert['severity']}] {name}: {alert['detail']}")
    else:
        lines.append("alerts      none firing")
    return "\n".join(lines)


def cmd_status(args: argparse.Namespace) -> int:
    config = _load_config(args)
    http = config.monitor.http
    try:
        code, body = asyncio.run(_http_get(http.host, http.port, "/status"))
    except (TimeoutError, OSError) as exc:
        print(f"error: cannot reach the monitor at {http}: {exc}", file=sys.stderr)
        return EXIT_FAILED
    if code != 200:
        print(f"error: monitor answered HTTP {code}", file=sys.stderr)
        return EXIT_FAILED
    if args.json:
        print(body, end="")
        return EXIT_OK
    print(format_status(json.loads(body)))
    return EXIT_OK


def cmd_report(args: argparse.Namespace) -> int:
    try:
        events = read_events(args.events)
    except OSError as exc:
        print(f"error: cannot read {args.events}: {exc}", file=sys.stderr)
        return EXIT_FAILED
    text = report.render(events, source=Path(args.events).name)
    if args.output:
        Path(args.output).write_text(text, encoding="utf-8")
        print(f"wrote {args.output}")
    else:
        print(text, end="")
    return EXIT_OK


def _print_outcome(outcome: scenarios.Outcome) -> None:
    for incident in outcome.incidents:
        print(f"  {report.summary_line(incident)}")
        for diagnosis in incident.diagnoses:
            print(f"  cause: {diagnosis['title']}")
            print(f"         where: {diagnosis['where']}; confidence: {diagnosis['confidence']}")
    if outcome.timed_out:
        print("  FAIL  the incident did not close before the timeout")
    for label, ok, detail in outcome.checks:
        print(f"  {'ok  ' if ok else 'FAIL'}  {label}: {detail}")
    print(f"  report: {outcome.report_path}")


def cmd_scenario(args: argparse.Namespace) -> int:
    if args.name == "list":
        for scenario in scenarios.SCENARIOS:
            print(f"{scenario.name:<20}{scenario.summary}")
        return EXIT_OK
    if args.name == "all":
        selected = list(scenarios.SCENARIOS)
    elif args.name in scenarios.BY_NAME:
        selected = [scenarios.BY_NAME[args.name]]
    else:
        names = ", ".join(scenarios.BY_NAME)
        print(f"error: unknown scenario {args.name!r}; choose one of: {names}, all, list", file=sys.stderr)
        return EXIT_USAGE

    out_dir = Path(args.out)
    failed: list[str] = []
    for scenario in selected:
        print(f"\n== {scenario.name}: {scenario.summary}")
        try:
            outcome = asyncio.run(
                scenarios.run_scenario(scenario, out_dir, say=lambda text: print(f"  {text}"))
            )
        except RuntimeError as exc:
            print(f"  FAIL  {exc}")
            failed.append(scenario.name)
            continue
        _print_outcome(outcome)
        if not outcome.passed:
            failed.append(scenario.name)
    print()
    if failed:
        print(f"{len(failed)} of {len(selected)} scenario(s) failed: {', '.join(failed)}")
        return EXIT_FAILED
    print(f"{len(selected)} of {len(selected)} scenario(s) passed")
    return EXIT_OK


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="venuewatch",
        description="A trading-connectivity lab: a simulated exchange, and the monitoring, "
        "fault injection and automated recovery around it.",
    )
    parser.add_argument("--version", action="version", version=f"venuewatch {__version__}")
    parser.add_argument("--quiet", action="store_true", help="log warnings and errors only")
    commands = parser.add_subparsers(dest="subcommand", required=True)

    exchange = commands.add_parser("exchange", help="run the simulated exchange")
    _add_config_options(exchange)
    exchange.add_argument("--quiet", action="store_true", default=argparse.SUPPRESS, help=argparse.SUPPRESS)
    exchange.set_defaults(handler=cmd_exchange)

    monitor = commands.add_parser("monitor", help="run the monitoring agent")
    _add_config_options(monitor)
    monitor.add_argument("--event-log", metavar="FILE", help="append events to this JSONL file")
    monitor.set_defaults(handler=cmd_monitor)

    inject = commands.add_parser(
        "inject",
        help="inject a fault into a running exchange",
        description="Commands: status, clear, feed.drop line=A pct=30, feed.mute line=A|B|all, "
        "feed.unmute, feed.skip count=N, feed.burst count=N, rerequest.mute, rerequest.unmute, "
        "gw.stall, gw.unstall, gw.delay ms=N, gw.disconnect down_s=N",
    )
    _add_config_options(inject)
    inject.add_argument("command", help="control command, for example feed.drop")
    inject.add_argument("arguments", nargs="*", metavar="key=value")
    inject.add_argument("--json", action="store_true", help="print the exchange's full status")
    inject.set_defaults(handler=cmd_inject)

    status = commands.add_parser("status", help="show a running monitor's view of the venue")
    _add_config_options(status)
    status.add_argument("--json", action="store_true", help="print the raw snapshot")
    status.set_defaults(handler=cmd_status)

    reporter = commands.add_parser("report", help="turn an event log into an incident report")
    reporter.add_argument("events", metavar="EVENTS.jsonl")
    reporter.add_argument("-o", "--output", metavar="FILE", help="write Markdown here instead of stdout")
    reporter.set_defaults(handler=cmd_report)

    scenario = commands.add_parser("scenario", help="run scripted fault scenarios end to end")
    scenario.add_argument("name", help="a scenario name, 'all' or 'list'")
    scenario.add_argument("--out", default="out", metavar="DIR", help="where to write logs and reports")
    scenario.set_defaults(handler=cmd_scenario)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.WARNING if args.quiet else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )
    try:
        return int(args.handler(args))
    except ConfigError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except OSError as exc:
        # Most often a port already in use, or multicast unavailable.
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_FAILED
    except KeyboardInterrupt:
        return 130
