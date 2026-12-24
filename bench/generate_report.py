#!/usr/bin/env python3
"""Generate Markdown benchmark reports from run_bench_matrix.sh output."""

import argparse
import re
import sys
from typing import Dict, List, Optional


SCENARIO_RE = re.compile(r"^\s*==\s*(.+?)\s*$")
QPS_RE = re.compile(r"^\s*QPS\s*\(req/s\):\s*([+-]?[\d.]+)")
THROUGHPUT_RE = re.compile(r"^\s*Wire Throughput\s*\(MB/s\):\s*([+-]?[\d.]+)")
REQUESTS_RE = re.compile(r"^\s*Total Requests:\s*([\d,]+)")
LATENCY_RE = re.compile(r"^\s*Latency\s*\(us\):\s*(.*)$")
LATENCY_PAIR_RE = re.compile(r"(avg|min|p50|p90|p95|p99|p99\.9|max)=([+-]?[\d.]+)")


def parse_text(text: str) -> List[Dict[str, object]]:
    scenarios: List[Dict[str, object]] = []
    current: Optional[Dict[str, object]] = None

    for line in text.splitlines():
        m = SCENARIO_RE.match(line)
        if m:
            name = m.group(1).strip()
            if not name or set(name) <= {"="}:
                continue
            current = {"scenario": name}
            scenarios.append(current)
            continue

        if current is None:
            continue

        m = REQUESTS_RE.match(line)
        if m:
            current["requests"] = int(m.group(1).replace(",", ""))
            continue

        m = QPS_RE.match(line)
        if m:
            current["qps"] = float(m.group(1))
            continue

        m = THROUGHPUT_RE.match(line)
        if m:
            current["throughput"] = float(m.group(1))
            continue

        m = LATENCY_RE.match(line)
        if m:
            for key, value in LATENCY_PAIR_RE.findall(m.group(1)):
                current[key] = float(value)
            continue

    # Only keep scenarios that carry benchmark metrics.
    return [s for s in scenarios if "qps" in s and "p50" in s and "p99" in s]


def fmt_float(value: object, decimals: int = 2) -> str:
    if value is None:
        return "-"
    try:
        return f"{float(value):,.{decimals}f}"
    except (TypeError, ValueError):
        return str(value)


def fmt_latency(value: object) -> str:
    if value is None:
        return "-"
    try:
        f = float(value)
    except (TypeError, ValueError):
        return str(value)
    if abs(f - round(f)) < 1e-9:
        return f"{int(round(f)):,}"
    return f"{f:,.2f}"


def fmt_signed(value: object, decimals: int = 0) -> str:
    if value is None:
        return "-"
    try:
        f = float(value)
    except (TypeError, ValueError):
        return str(value)
    if decimals == 0:
        return f"{int(round(f)):+,}"
    return f"{f:+,.{decimals}f}"


def render_table(scenarios: List[Dict[str, object]]) -> str:
    headers = [
        "Scenario",
        "Requests",
        "QPS (req/s)",
        "Wire Throughput (MB/s)",
        "Avg (us)",
        "P50 (us)",
        "P95 (us)",
        "P99 (us)",
        "P99.9 (us)",
        "Max (us)",
    ]
    align = [":---"] + ["---:"] * (len(headers) - 1)
    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(align) + " |",
    ]
    for s in scenarios:
        requests = s.get("requests")
        requests_str = f"{int(requests):,}" if requests is not None else "-"
        row = [
            str(s["scenario"]),
            requests_str,
            fmt_float(s.get("qps"), 2),
            fmt_float(s.get("throughput"), 2),
            fmt_float(s.get("avg"), 2),
            fmt_latency(s.get("p50")),
            fmt_latency(s.get("p95")),
            fmt_latency(s.get("p99")),
            fmt_latency(s.get("p99.9")),
            fmt_latency(s.get("max")),
        ]
        lines.append("| " + " | ".join(row) + " |")
    return "\n".join(lines)


def render_compare(base: List[Dict[str, object]],
                   curr: List[Dict[str, object]]) -> str:
    base_by_name = {str(s["scenario"]): s for s in base}
    matched = []
    for c in curr:
        name = str(c["scenario"])
        b = base_by_name.get(name)
        if b is not None:
            matched.append((name, b, c))
        else:
            print(f"note: scenario missing from base: {name}", file=sys.stderr)

    curr_names = {str(c["scenario"]) for c in curr}
    for b in base:
        name = str(b["scenario"])
        if name not in curr_names:
            print(f"note: scenario missing from current: {name}", file=sys.stderr)

    headers = [
        "Scenario",
        "Base QPS",
        "Curr QPS",
        "Δ QPS",
        "Base P50",
        "Curr P50",
        "Δ P50 (us)",
        "Base P99",
        "Curr P99",
        "Δ P99 (us)",
    ]
    align = [":---"] + ["---:"] * (len(headers) - 1)
    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(align) + " |",
    ]
    for name, b, c in matched:
        b_qps = float(b["qps"])
        c_qps = float(c["qps"])
        qps_pct = ((c_qps - b_qps) / b_qps * 100.0) if b_qps else None
        qps_delta = f"{qps_pct:+.1f}%" if qps_pct is not None else "n/a"
        p50_diff = float(c["p50"]) - float(b["p50"])
        p99_diff = float(c["p99"]) - float(b["p99"])
        row = [
            name,
            fmt_float(b_qps, 2),
            fmt_float(c_qps, 2),
            qps_delta,
            fmt_latency(b.get("p50")),
            fmt_latency(c.get("p50")),
            fmt_signed(p50_diff),
            fmt_latency(b.get("p99")),
            fmt_latency(c.get("p99")),
            fmt_signed(p99_diff),
        ]
        lines.append("| " + " | ".join(row) + " |")
    return "\n".join(lines)


def read_text(path: Optional[str]) -> str:
    if path is None or path == "-":
        return sys.stdin.read()
    with open(path, "r", encoding="utf-8") as fh:
        return fh.read()


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Render run_bench_matrix.sh output as a Markdown table.")
    parser.add_argument("path", nargs="?", help="Input file (default: stdin)")
    parser.add_argument("--compare", nargs=2, metavar=("BASE", "CURR"),
                        help="Compare two benchmark output files")
    args = parser.parse_args(argv)

    if args.compare:
        base = parse_text(read_text(args.compare[0]))
        curr = parse_text(read_text(args.compare[1]))
        if not base or not curr:
            print("warning: no benchmark scenarios parsed", file=sys.stderr)
        print(render_compare(base, curr))
        return 0

    scenarios = parse_text(read_text(args.path))
    if not scenarios:
        print("warning: no benchmark scenarios parsed", file=sys.stderr)
    print(render_table(scenarios))
    return 0


if __name__ == "__main__":
    sys.exit(main())
