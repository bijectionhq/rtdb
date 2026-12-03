"""Exercise the repair join launcher in the Reclaim Lean environment."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile


def main(lean):
    launcher = Path(__file__).with_name("TraceMain.lean")
    command = [*lean, "--run", str(launcher), "--repair-join"]
    anchor = {
        "residence": "/replica/base", "anchor_block": 5, "anchor_boundary": 10,
        "anchor_root": [10] * 32, "inventory": [21] * 32, "observed_inventory": [21] * 32,
    }
    target = {
        "invocation": "67a07a55-b4fb-4b13-87d7-f16fd5c134dc", "block": 7,
        "boundary": 13, "root": [11] * 32,
    }
    enrolled = anchor | {"event": "repair-inventory-enrolled", "target": None}
    verified = anchor | {"event": "repair-inventory-verified", "target": target}
    replayed = anchor | {"event": "repair-replayed", "target": target}
    with tempfile.TemporaryDirectory(prefix="rtdb-repair-trace-") as temporary:
        for case, captures, code, message in (
            ("distinct captures", [[replayed], [enrolled], [verified]], 0,
             "Checked 2 repair inventory joins"),
            ("same capture witness after replay", [[enrolled, replayed, verified], [verified]], 1,
             "repair replay lacks its verified staged inventory"),
            ("enrollment after replay with verification elsewhere", [[replayed, enrolled], [verified]], 1,
             "repair replay precedes its observed durable enrollment"),
            ("no verified or replayed effect", [[enrolled]], 1,
             "no verified repair or replay observations"),
            ("missing trace path", [], 2, "qualification/TraceMain.lean --repair-join TRACE.jsonl"),
        ):
            paths = []
            for index, capture in enumerate(captures):
                path = Path(temporary) / f"capture-{index}.jsonl"
                path.write_text("".join(json.dumps(row) + "\n" for row in capture))
                paths.append(str(path))
            result = subprocess.run([*command, *paths], capture_output=True, text=True, timeout=30)
            output = result.stdout if code == 0 else result.stderr
            if result.returncode != code or message not in output:
                raise ValueError(f"{case}: exit {result.returncode}\n{result.stdout}{result.stderr}")
            print(f"{case}: exit {code}")


if __name__ == "__main__":
    main(sys.argv[1:] or ["lean"])
