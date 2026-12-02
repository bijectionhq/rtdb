"""Check the real local ledger and provider trace against the reclamation verifier."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def main():
    root = Path(__file__).resolve().parents[4]
    verification = root / "verification/rtdb"
    if os.environ.get("BIJECTION_LOCAL_EXECUTION") != "owner-authorized":
        sys.exit("Run this storage check with the owner-authorized build guard.")
    heavy = os.environ.get("RTDB_HEAVY", str(Path.home() / "code/lk-kernel-wave/heavy.sh"))
    lake = os.environ.get("RTDB_LAKE", str(Path.home() / ".elan/bin/lake"))
    lean = f"+{os.environ.get('RTDB_LEAN_TOOLCHAIN', 'leanprover/lean4:v4.35.0')}"

    test = subprocess.run(
        [
            heavy, "cargo", "test", "--locked", "-p", "rtdb-storage", "--features=remote", "--lib",
            "delete_granted_retires_late_bytes_without_deleting_an_equal_allocation", "--", "--nocapture",
        ],
        cwd=root / "rust",
        env={**os.environ, "RTDB_CAPTURE_RECLAMATION_TRACE": "1"},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    if test.returncode:
        sys.exit(test.stdout)
    rows = [
        json.loads(line.removeprefix("RTDB_DST "))
        for line in test.stdout.splitlines()
        if line.startswith("RTDB_DST ")
    ]
    first_delete = next(
        (row for row in rows if row["event"] == "reclamation_delete_confirmed"), None,
    )
    if first_delete is None:
        sys.exit("The storage test emitted no confirmed provider deletion.")

    subprocess.run(
        [heavy, lake, lean, "build", "RTDB.Reclaim.Native", "RTDB.Reclaim.Trace"],
        cwd=verification, check=True,
    )
    launcher = root / "rust/crates/reclaim/qualification/TraceMain.lean"
    checker = [
        heavy, lake, lean, "env", "lean", "--run", str(launcher), "--native",
    ]
    with tempfile.TemporaryDirectory(prefix="rtdb-reclaim-trace-") as directory:
        path = Path(directory) / "provider.jsonl"

        def write_trace():
            path.write_text("".join(json.dumps(row) + "\n" for row in rows))

        write_trace()
        subprocess.run([*checker, str(path)], cwd=verification, check=True)

        first_delete["grant"]["digest"] = "0" * 64
        write_trace()
        rejected = subprocess.run(
            [*checker, str(path)], cwd=verification, capture_output=True, text=True,
        )
        expected = "provider effect precedes its exact grant observation"
        if rejected.returncode == 0 or expected not in rejected.stderr:
            sys.exit(f"Expected trace rejection: {expected}\n{rejected.stdout}{rejected.stderr}")
        print(f"Negative control: {rejected.stderr.strip()}")


if __name__ == "__main__":
    main()
