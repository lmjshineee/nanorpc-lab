#!/usr/bin/env python3
"""Generate Markdown benchmark reports from run_bench_matrix.sh output."""

import argparse
import math
import re
import sys
from typing import Dict, List, Optional


MAX_INPUT_BYTES = 16 * 1024 * 1024  # 16 MiB cap on report input

SCENARIO_RE = re.compile(r"^\s*==\s*(.+?)\s*$")
NONNEG_FLOAT_PATTERN = r"\d+(?:\.\d+)?"
NONNEG_INT_PATTERN = r"\d+(?:,\d{3})*|\d+"

REQUESTS_RE = re.compile(rf"^\s*Total Requests:\s*({NONNEG_INT_PATTERN})\s*$")
SUCCESSES_RE = re.compile(
    rf"^\s*Successes:\s*({NONNEG_INT_PATTERN})\s+Failures:\s*({NONNEG_INT_PATTERN})"
    rf"\s+Retries:\s*({NONNEG_INT_PATTERN})\s*$"
)
QPS_RE = re.compile(rf"^\s*QPS\s*\(req/s\):\s*({NONNEG_FLOAT_PATTERN})\s*$")
THROUGHPUT_RE = re.compile(rf"^\s*Wire Throughput\s*\(MB/s\):\s*({NONNEG_FLOAT_PATTERN})\s*$")
LATENCY_RE = re.compile(r"^\s*Latency\s*\(us\):\s*(.+?)\s*$")
LATENCY_TOKEN_RE = re.compile(
    rf"^(avg|min|p50|p90|p95|p99|p99\.9|max)=({NONNEG_FLOAT_PATTERN})$"
)


def parse_nonneg_float(raw: str) -> Optional[float]:
    try:
        value = float(raw)
    except ValueError:
        return None
    if not math.isfinite(value) or value < 0.0:
        return None
    return value


def parse_nonneg_int(raw: str) -> Optional[int]:
    try:
        value = int(raw.replace(",", ""))
    except ValueError:
        return None
    return value if value >= 0 else None


def escape_md_cell(text: str) -> str:
    return text.replace("|", "\\|").replace("\r", " ").replace("\n", " ")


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
            val = parse_nonneg_int(m.group(1))
            if val is not None:
                current["requests"] = val
            continue

        m = SUCCESSES_RE.match(line)
        if m:
            succ = parse_nonneg_int(m.group(1))
            fail = parse_nonneg_int(m.group(2))
            ret = parse_nonneg_int(m.group(3))
            if succ is not None and fail is not None and ret is not None:
                current["successes"] = succ
                current["failures"] = fail
                current["retries"] = ret
            continue

        m = QPS_RE.match(line)
        if m:
            val = parse_nonneg_float(m.group(1))
            if val is not None:
                current["qps"] = val
            continue

        m = THROUGHPUT_RE.match(line)
        if m:
            val = parse_nonneg_float(m.group(1))
            if val is not None:
                current["throughput"] = val
            continue

        m = LATENCY_RE.match(line)
        if m:
            parsed_pairs: Dict[str, float] = {}
            valid_line = True
            for token in m.group(1).split():
                tm = LATENCY_TOKEN_RE.match(token)
                if not tm:
                    valid_line = False
                    break
                fval = parse_nonneg_float(tm.group(2))
                if fval is None or tm.group(1) in parsed_pairs:
                    valid_line = False
                    break
                parsed_pairs[tm.group(1)] = fval
            if valid_line:
                current.update(parsed_pairs)
            continue

    # Only keep scenarios carrying complete, finite core metrics.
    result: List[Dict[str, object]] = []
    for s in scenarios:
        if "qps" in s and "p50" in s and "p99" in s:
            result.append(s)
    return result


def validate_scenarios(scenarios: List[Dict[str, object]], label: str) -> List[str]:
    errors: List[str] = []
    if not scenarios:
        errors.append(f"{label}: no valid benchmark scenarios parsed")
        return errors

    seen = set()
    for s in scenarios:
        name = str(s["scenario"])
        if name in seen:
            errors.append(f"{label}: duplicate scenario name: {name}")
        seen.add(name)
        failures = s.get("failures")
        if isinstance(failures, int) and failures > 0:
            errors.append(f"{label}: scenario '{name}' reported Failures={failures}")
    return errors


def fmt_float(value: object, decimals: int = 2) -> str:
    if value is None:
        return "-"
    try:
        f = float(value)
    except (TypeError, ValueError):
        return "-"
    if not math.isfinite(f):
        return "-"
    return f"{f:,.{decimals}f}"


def fmt_latency(value: object) -> str:
    if value is None:
        return "-"
    try:
        f = float(value)
    except (TypeError, ValueError):
        return "-"
    if not math.isfinite(f):
        return "-"
    if abs(f - round(f)) < 1e-9:
        return f"{int(round(f)):,}"
    return f"{f:,.2f}"


def fmt_signed(value: object, decimals: int = 0) -> str:
    if value is None:
        return "-"
    try:
        f = float(value)
    except (TypeError, ValueError):
        return "-"
    if not math.isfinite(f):
        return "-"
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
        requests_str = f"{int(requests):,}" if isinstance(requests, int) else "-"
        row = [
            escape_md_cell(str(s["scenario"])),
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
        qps_pct = (
            ((c_qps - b_qps) / b_qps * 100.0)
            if (math.isfinite(b_qps) and math.isfinite(c_qps) and b_qps > 0.0)
            else None
        )
        qps_delta = f"{qps_pct:+.1f}%" if (qps_pct is not None and math.isfinite(qps_pct)) else "n/a"
        p50_diff = float(c["p50"]) - float(b["p50"])
        p99_diff = float(c["p99"]) - float(b["p99"])
        row = [
            escape_md_cell(name),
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
        data = sys.stdin.read(MAX_INPUT_BYTES + 1)
    else:
        with open(path, "r", encoding="utf-8") as fh:
            data = fh.read(MAX_INPUT_BYTES + 1)
    if len(data) > MAX_INPUT_BYTES:
        raise ValueError(f"input exceeds maximum size ({MAX_INPUT_BYTES} bytes)")
    return data


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Render run_bench_matrix.sh output as a Markdown table.")
    parser.add_argument("path", nargs="?", help="Input file (default: stdin)")
    parser.add_argument("--compare", nargs=2, metavar=("BASE", "CURR"),
                        help="Compare two benchmark output files")
    args = parser.parse_args(argv)

    if args.compare and args.path is not None:
        parser.error("cannot specify both positional path and --compare")

    try:
        if args.compare:
            base = parse_text(read_text(args.compare[0]))
            curr = parse_text(read_text(args.compare[1]))
            errors = validate_scenarios(base, "base") + validate_scenarios(curr, "curr")
            if errors:
                for err in errors:
                    print(f"error: {err}", file=sys.stderr)
                return 1
            print(render_compare(base, curr))
            return 0

        scenarios = parse_text(read_text(args.path))
        errors = validate_scenarios(scenarios, "input")
        if errors:
            for err in errors:
                print(f"error: {err}", file=sys.stderr)
            return 1
        print(render_table(scenarios))
        return 0
    except (OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
