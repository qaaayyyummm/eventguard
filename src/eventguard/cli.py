"""Command line: run the chaos simulation against EventGuard."""
from __future__ import annotations

import argparse
import json

from .chaos import run_chaos
from .stores import MemoryStore, SQLiteStore


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="eventguard", description="Reliable ingestion for unreliable device events")
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("chaos", help="hammer EventGuard with duplicates, reordering, drops and handler failures")
    c.add_argument("--devices", type=int, default=5)
    c.add_argument("--per-device", type=int, default=200)
    c.add_argument("--dup", type=float, default=0.15, help="duplicate probability")
    c.add_argument("--reorder", type=float, default=0.25, help="reorder probability")
    c.add_argument("--drop", type=float, default=0.03, help="drop-in-transit probability")
    c.add_argument("--fail", type=float, default=0.10, help="handler failure probability per attempt")
    c.add_argument("--seed", type=int, default=1)
    c.add_argument("--sqlite", metavar="PATH", help="use a SQLite store instead of memory")
    c.add_argument("--json", action="store_true")
    a = p.parse_args(argv)

    store = SQLiteStore(a.sqlite) if a.sqlite else MemoryStore()
    report = run_chaos(a.devices, a.per_device, a.dup, a.reorder, a.drop, a.fail, a.seed, store)
    summary = report.summary()
    if a.json:
        print(json.dumps(summary, indent=2))
    else:
        for key, value in summary.items():
            if key != "violations":
                print(f"{key:<30} {value}")
        for v in report.violations:
            print(f"VIOLATION: {v}")
        print("RESULT:", "all invariants hold" if report.ok else "INVARIANTS BROKEN")
    return 0 if report.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
