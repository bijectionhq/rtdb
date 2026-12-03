"""Check the residence projector against the retained authority fixture and controls."""

from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
import tempfile


def main(lean):
    qualification = Path(__file__).resolve().parent
    root = qualification.parents[3]
    fixture = root / "verification/traces/residence-authorities.json"
    expected = json.loads((qualification / "residence_authorities_rows.json").read_text())
    observed = json.loads(fixture.read_text())
    cases = json.loads((root / "verification/cases/tla-ResidenceCompositionReplay.json").read_text())["cases"]
    command = [*lean, "--run", str(qualification / "ResidenceProjectionMain.lean")]
    actual = subprocess.run([*command, str(fixture)], capture_output=True, text=True, timeout=30)
    if actual.returncode or json.loads(actual.stdout) != expected:
        raise ValueError(f"authority projection changed: {actual.stdout}{actual.stderr}")

    controls = [control for case in cases for control in case.get("projection_controls", [])]
    if not controls:
        raise ValueError("missing authority projection controls")
    with tempfile.TemporaryDirectory(prefix="rtdb-residence-projection-") as temporary:
        path = Path(temporary) / "control.json"

        def refuse(trace, expected):
            path.write_text(json.dumps(trace))
            refused = subprocess.run([*command, str(path)], capture_output=True, text=True, timeout=30)
            if refused.returncode != 1 or expected not in refused.stderr:
                raise ValueError(f"expected {expected}: {refused.stdout}{refused.stderr}")

        for control in controls:
            changed = deepcopy(observed)
            events = changed["events"]
            position = next(i for i, event in enumerate(events) if event["event"] == control["event"])
            events[position][control["field"]] = control["value"]
            refuse(changed, f"composed observation {position + 1}:")

        aliased = deepcopy(observed)
        replacement = aliased["publications"]["new"]
        shared_address = aliased["publications"]["old"] | {"epoch": replacement["epoch"]}
        aliased["publications"]["new"] = shared_address
        for event in aliased["events"]:
            if event.get("publication") == replacement:
                event["publication"] = shared_address
        refuse(aliased, "invalid or aliased publication")

        absent = deepcopy(observed)
        absent["answer"] = None
        for event in absent["events"]:
            if "answer" in event:
                event["answer"] = None
        refuse(absent, "transport observation names another answer")
    print(f"Projected {len(expected)} authority observations and refused {len(controls) + 2} controls")


if __name__ == "__main__":
    main(sys.argv[1:] or ["lean"])
