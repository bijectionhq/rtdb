#!/usr/bin/env python3
"""Compare paired baseline vs candidate RTDB benchmark results with ratio budgets."""

import argparse
import json
import sys


def load(pattern, reps):
    return [json.load(open(pattern % r)) for r in reps]


def val(x):
    if isinstance(x, dict):
        return x.get("p50_ms", x.get("rows_per_s"))
    return x


def is_higher_better(metric):
    return any(s in metric for s in ("qps", "tps", "ops", "ingest"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", default="baseline", help="Label for the baseline RTDB binary run")
    parser.add_argument("--candidate", default="candidate", help="Label for the candidate RTDB binary run")
    parser.add_argument("--reps", type=int, default=2, help="Number of paired repetitions")
    parser.add_argument(
        "--min-speedup",
        type=float,
        default=0.95,
        help="Minimum acceptable candidate/baseline ratio before reporting REGRESSION",
    )
    args = parser.parse_args()
    reps = list(range(1, args.reps + 1))

    failed = False
    for proto, pat in [("pgwire", "result-%s-%d.json"), ("flight", "result-flight-%s-%d.json")]:
        base = load(pat.replace("%s", args.baseline), reps)
        cand = load(pat.replace("%s", args.candidate), reps)
        print(
            f"\n== {proto}: metric | {args.baseline} (best of {args.reps}) | "
            f"{args.candidate} (best of {args.reps}) | candidate/baseline ratio"
        )
        for k in base[0]:
            if k not in cand[0]:
                continue
            bv = [val(x[k]) for x in base]
            cv = [val(x[k]) for x in cand]
            if is_higher_better(k):
                bb, cb = max(bv), max(cv)
                ratio = cb / bb if bb else float("nan")
            else:
                bb, cb = min(bv), min(cv)
                ratio = bb / cb if cb else float("nan")
            ok = ratio >= args.min_speedup
            if not ok:
                failed = True
            flag = "PASS" if ok else "REGR"
            print(f"{flag} {k:30} {bb:12.2f} {cb:12.2f}   x{ratio:6.2f}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
