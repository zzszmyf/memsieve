#!/usr/bin/env python3
"""Compare Criterion output against the committed baseline JSON (issue #20).

Usage: python3 crates/memsieve-core/benches/check_regression.py [--baseline PATH] [--threshold 0.20]

Reads target/criterion/**/new/estimates.json (median point estimate in ns) and
fails if any benchmark present in both the baseline and the current run is
slower by more than the threshold (default 20%). Missing/extra benchmarks are
reported; a missing baseline entry is ignored so new benches do not break CI.
"""
import argparse
import glob
import json
import os
import sys

BENCH_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_BASELINE = os.path.join(BENCH_DIR, "baseline.json")
DEFAULT_CRITERION = os.path.join(BENCH_DIR, "..", "..", "..", "target", "criterion")


def collect(criterion_dir):
    current = {}
    pattern = os.path.join(criterion_dir, "**", "new", "estimates.json")
    for path in glob.glob(pattern, recursive=True):
        rel = os.path.relpath(os.path.dirname(os.path.dirname(path)), criterion_dir)
        with open(path) as f:
            data = json.load(f)
        current[rel.replace(os.sep, "/")] = float(data["median"]["point_estimate"])
    return current


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--baseline", default=DEFAULT_BASELINE)
    ap.add_argument("--criterion-dir", default=DEFAULT_CRITERION)
    ap.add_argument("--threshold", type=float, default=float(os.environ.get("BENCH_MAX_REGRESSION", "0.20")))
    args = ap.parse_args(argv)

    with open(args.baseline) as f:
        baseline = json.load(f)
    current = collect(args.criterion_dir)
    if not current:
        print(f"error: no Criterion results found under {args.criterion_dir}", file=sys.stderr)
        return 2

    regressions = []
    rows = []
    for name in sorted(baseline):
        base = float(baseline[name])
        if name not in current:
            rows.append((name, base, None, None, "missing"))
            continue
        cur = current[name]
        change = (cur / base - 1.0) if base > 0 else 0.0
        status = "OK"
        if change > args.threshold:
            status = "REGRESSION"
            regressions.append((name, base, cur, change))
        rows.append((name, base, cur, change, status))

    for name in sorted(set(current) - set(baseline)):
        rows.append((name, None, current[name], None, "new"))

    print(f"{'benchmark':32} {'baseline(ns)':>14} {'current(ns)':>14} {'change':>9}  status")
    for name, base, cur, change, status in rows:
        b = f"{base:.1f}" if base is not None else "-"
        c = f"{cur:.1f}" if cur is not None else "-"
        ch = f"{change * 100:+.1f}%" if change is not None else "-"
        print(f"{name:32} {b:>14} {c:>14} {ch:>9}  {status}")

    if regressions:
        print(f"\n{len(regressions)} regression(s) above {args.threshold * 100:.0f}% threshold:", file=sys.stderr)
        for name, base, cur, change in regressions:
            print(f"  {name}: {cur:.1f} ns vs baseline {base:.1f} ns ({change * 100:+.1f}%)", file=sys.stderr)
        return 1
    print(f"\nNo regressions above {args.threshold * 100:.0f}% threshold.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
