"""Check the standalone RTDB takeover scenarios and their negative controls."""

import argparse
from pathlib import Path
import re
import subprocess
import tempfile


BASELINES = ("", "_kafka", "_lease", "_progress", "_kafka_progress")
CONTROLS = {
    "_control_ack": "AcksCovered",
    "_control_catchup": "ServeAfterCatchUp",
    "_control_drain": "NoLateService",
    "_control_guard": "GuardedSealWaited",
    "_control_install": "AppendAfterInstall",
    "_control_response_time": "NoLateService",
    "_control_restart": "LeaseClearedOnRestart",
    "_control_stale_read": "FreshReadCovers",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True)
    parser.add_argument("--tlc", type=Path, required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    for case in (*BASELINES, *CONTROLS):
        config = f"RTDBTakeover{case}.cfg"
        with tempfile.TemporaryDirectory(prefix="rtdb-takeover-") as metadir:
            result = subprocess.run(
                [args.java, "-Xmx1g", "-XX:+UseParallelGC", "-cp", args.tlc, "tlc2.TLC",
                 "-workers", "2", "-metadir", metadir,
                 "-config", config, "RTDBTakeover.tla"],
                cwd=root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120,
            )
        violated = CONTROLS.get(case)
        if violated:
            if not result.returncode or f"Invariant {violated} is violated" not in result.stdout:
                raise SystemExit(f"{config}: expected a counterexample to {violated}\n{result.stdout}")
            print(f"{config}: rejected by {violated}", flush=True)
        else:
            states = re.search(r"([\d,]+) distinct states found, 0 states left on queue", result.stdout)
            if result.returncode or not states or "No error has been found." not in result.stdout:
                raise SystemExit(f"{config}: incomplete model check\n{result.stdout}")
            print(f"{config}: {states[1]} distinct states, no violation", flush=True)


if __name__ == "__main__":
    main()
