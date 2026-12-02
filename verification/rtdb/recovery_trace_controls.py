"""Check successful recovery traces and the verdict of each invalid schedule."""

import json
from pathlib import Path
import subprocess
import tempfile


HERE = Path(__file__).resolve().parent
FIXTURES = HERE / "recovery_fixtures"
TRACE_CHECKER = HERE / ".lake/build/bin/rtdb-tracecheck"


def check(path, expected, *, accepted):
    result = subprocess.run([TRACE_CHECKER, path], text=True, capture_output=True, check=False)
    output = result.stdout if accepted else result.stderr
    if (result.returncode == 0) != accepted or expected not in output:
        raise ValueError(f"{path.name}: expected {expected}\n{result.stdout}{result.stderr}")
    print(f"{path.name}: {expected}")


def main():
    recovered = FIXTURES / "recovered.jsonl"
    check(recovered, "accepted recovery trace through 3", accepted=True)
    check(FIXTURES / "legacy.json", "accepted recovery and trim trace", accepted=True)

    source = [json.loads(row) for row in recovered.read_text().splitlines()]
    controls = {
        "badAppend": ("badAppend", [{"append": {"atPosition": 2}}]),
        "invalidAnnouncement": ("invalidAnnouncement", [source[0], source[3]]),
        "unknownBase": ("unknownBase", [*source[:5], {"install": {"announceAt": 1, "target": 2}}]),
        "lostAcknowledgement": ("lostAcknowledgement", [*source, {"install": {"announceAt": 2, "target": 2}}]),
        "invalidApply": ("invalidApply", [source[0], {"append": {"atPosition": 2}}, {"apply": {"atPosition": 2}}]),
        "invalidDuplicate": ("invalidDuplicate", [source[0], {"duplicate": {"atPosition": 1}}]),
        "earlyAck": ("earlyAck", [source[0], source[2]]),
        "dishonestReadiness": ("dishonestReadiness", [*source[:5], source[6]]),
        "uncoveredFloor": ("uncoveredFloor", [*source[:4], {"trim": {"newFloor": 3}}]),
        "floorRewind": ("uncoveredFloor", [*source[:5], {"trim": {"newFloor": 1}}]),
    }
    with tempfile.TemporaryDirectory(prefix="rtdb-recovery-controls-") as directory:
        for name, (refusal, rows) in controls.items():
            trace = Path(directory) / f"{name}.jsonl"
            trace.write_text("".join(f"{json.dumps(row)}\n" for row in rows))
            check(trace, f"Refusal.{refusal}", accepted=False)


if __name__ == "__main__":
    main()
