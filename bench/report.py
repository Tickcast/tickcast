#!/usr/bin/env python3
"""Turns the results of bench/compare.sh into Markdown tables.

Usage: bench/report.py bench-results.jsonl [more.jsonl ...]

Every figure is the median of the runs made with the same server, test and
rate. Where the runs disagree, the lowest and highest follow in brackets.
Needs only the Python standard library.
"""

import json
import statistics
import sys
from collections import defaultdict

TESTS = {
    "B": "Many channels",
    "C": "One hot channel",
}


def load(paths):
    rows = []
    for path in paths:
        with open(path, encoding="utf-8") as file:
            for number, line in enumerate(file, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError as error:
                    sys.exit(f"{path}:{number}: not JSON: {error}")
    return rows


def server_order(name):
    # The project's own server first, the rest by name.
    return (not name.startswith("tickcast"), name)


def spread(values, digits=1, unit=""):
    """Median of `values`, with the range when the runs differ."""
    values = [v for v in values if v is not None]
    if not values:
        return "n/a"
    middle = statistics.median(values)
    text = f"{middle:,.{digits}f}{unit}"
    low, high = min(values), max(values)
    if f"{low:,.{digits}f}" != f"{high:,.{digits}f}":
        text += f" ({low:,.{digits}f} to {high:,.{digits}f})"
    return text


def table(header, rows):
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(row) + " |" for row in rows]
    return "\n".join(lines)


def setup_section(rows):
    latest = {}
    for row in rows:
        if row.get("kind") == "meta":
            latest[row["tags"]["server"]] = row
    if not latest:
        return ""
    body = []
    for server in sorted(latest, key=server_order):
        meta = latest[server]
        image = f"`{meta['image']}`"
        if meta.get("options"):
            image += f" with `{meta['options']}`"
        body.append(
            [
                server,
                image,
                meta["server_cpus"],
                meta["load_cpus"],
                meta["memory_limit"],
                "two" if meta.get("two_machines") else "one",
            ]
        )
    header = ["Server", "Image", "Server CPUs", "Generator CPUs", "Memory limit", "Machines"]
    return "## Setup\n\n" + table(header, body)


def memory_section(rows):
    runs = defaultdict(list)
    for row in rows:
        if row.get("kind") == "memory":
            runs[row["tags"]["server"]].append(row)
    if not runs:
        return ""
    body = []
    for server in sorted(runs, key=server_order):
        group = runs[server]
        connections = group[0]["connections"]
        if not all(r.get("alive", True) and r["held_kb"] > r["idle_kb"] for r in group):
            # The server died while the connections were opening.
            start = spread([r["idle_kb"] / 1024 for r in group], unit=" MB")
            died = "killed at the memory limit"
            body.append([server, f"{connections:,}", str(len(group)), start, died, "n/a", "n/a"])
            continue
        per_conn = [(r["held_kb"] - r["idle_kb"]) / r["connections"] for r in group]
        with_kernel = [
            r["cgroup_held_kb"] / r["connections"] for r in group if r.get("cgroup_held_kb")
        ]
        body.append(
            [
                server,
                f"{connections:,}",
                str(len(group)),
                spread([r["idle_kb"] / 1024 for r in group], unit=" MB"),
                spread([r["held_kb"] / 1024 for r in group], unit=" MB"),
                spread(per_conn, 2, " KB"),
                spread(with_kernel, 2, " KB"),
            ]
        )
    header = [
        "Server",
        "Connections",
        "Runs",
        "Memory at start",
        "Memory holding",
        "Per connection",
        "Container total per connection",
    ]
    note = (
        "\"Per connection\" is the growth in the server's resident memory. "
        "\"Container total\" is everything charged to the container divided by "
        "the connections, which adds the kernel's memory for each socket."
    )
    return "## A: memory per idle connection\n\n" + table(header, body) + "\n\n" + note


def fanout_section(rows, test):
    runs = defaultdict(list)
    cpu = defaultdict(list)
    for row in rows:
        tags = row.get("tags", {})
        if tags.get("test") != test:
            continue
        key = (tags["server"], row.get("rate"))
        if row.get("kind") == "cpu":
            cpu[key].append(row)
        elif "kind" not in row:
            runs[key].append(row)
    if not runs:
        return ""
    body = []
    for server, rate in sorted(runs, key=lambda k: (server_order(k[0]), k[1])):
        group = runs[(server, rate)]
        # Deliveries the run called for: every scheduled message to every
        # subscription of its channel.
        due = [
            r["publishes_scheduled"] * r["subscribed"] * r.get("subscriptions", 1) / r["channels"]
            for r in group
        ]
        offered = [d / r["duration_s"] for d, r in zip(due, group)]
        delivered = [
            100 * r["deliveries_received"] / d if d else 0.0 for d, r in zip(due, group)
        ]
        samples = cpu.get((server, rate), [])
        body.append(
            [
                server,
                str(rate),
                f"{statistics.median(offered):,.0f}",
                str(len(group)),
                spread(delivered, 1, "%"),
                spread([r["latency_p50_ms"] for r in group], 2),
                spread([r["latency_p99_ms"] for r in group], 2),
                spread([r["latency_p999_ms"] for r in group], 2),
                spread([r["publish_worst_lag_ms"] for r in group], 0),
                spread([s.get("server_busy_pct") for s in samples], 0, "%"),
                spread([s.get("load_busy_pct") for s in samples], 0, "%"),
            ]
        )
    first = next(iter(runs.values()))[0]
    title = (
        f"## {test}: {TESTS.get(test, test).lower()}, {first['connections']:,} subscribers "
        f"over {first['channels']} channel(s), {first['duration_s']} s"
    )
    header = [
        "Server",
        "Rate",
        "Deliveries/s offered",
        "Runs",
        "Delivered",
        "p50 ms",
        "p99 ms",
        "p99.9 ms",
        "Publisher behind, ms",
        "Server CPUs busy",
        "Generator CPUs busy",
    ]
    note = (
        "Rate is messages per second per channel. Latency runs from the time a "
        "message was scheduled to be published to the time a subscriber read it. "
        "\"Publisher behind\" is the worst delay between a publish's schedule and "
        "its sending: when it is large, the server's publish API or the generator "
        "was saturated and the run shows overload, not capacity. \"CPUs busy\" "
        "is how much of the time of the CPUs given to the server, or to the "
        "generator, was used during two seconds in the middle of the run, "
        "kernel network processing included."
    )
    return title + "\n\n" + table(header, body) + "\n\n" + note


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__.strip())
    rows = load(sys.argv[1:])
    sections = [setup_section(rows), memory_section(rows)]
    sections += [fanout_section(rows, test) for test in TESTS]
    print("\n\n".join(section for section in sections if section))


if __name__ == "__main__":
    main()
