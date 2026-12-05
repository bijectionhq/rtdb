"""Check the real local ledger and provider trace against the reclamation verifier."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def capture(root, heavy, name):
    test = subprocess.run(
        [
            heavy, "cargo", "test", "--locked", "-p", "rtdb-unit-store", "--features=remote", "--lib",
            name, "--", "--nocapture",
        ],
        cwd=root / "rust",
        env={**os.environ, "RTDB_CAPTURE_RECLAMATION_TRACE": "1"},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    if test.returncode:
        sys.exit(test.stdout)
    return [
        json.loads(line.removeprefix("RTDB_DST "))
        for line in test.stdout.splitlines()
        if line.startswith("RTDB_DST ")
    ]


def check_trace(checker, verification, path, rows, expected_rejection=None):
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    if expected_rejection is None:
        subprocess.run([*checker, str(path)], cwd=verification, check=True)
        return
    rejected = subprocess.run(
        [*checker, str(path)], cwd=verification, capture_output=True, text=True,
    )
    if rejected.returncode == 0 or expected_rejection not in rejected.stderr:
        sys.exit(f"Expected trace rejection: {expected_rejection}\n{rejected.stdout}{rejected.stderr}")
    print(f"Negative control: {rejected.stderr.strip()}")


def session_expiry(rows):
    transitions = ["register_session", "replace_session", "renew_session", "expire_session"]
    updates = [
        row for row in rows
        if row["event"] == "reclamation_cas"
        and row.get("change") in transitions
        and row["outcome"] == "committed"
    ]
    if [row["change"] for row in updates] != transitions:
        sys.exit("The storage trace differed from the fixture's committed session changes.")
    registration, replacement, renewal, expiry = (row["session"] for row in updates)
    if (
        registration["cuts"] != [{"first": 2, "last": None}]
        or replacement["cuts"] != [{"first": 2, "last": 2}, {"first": 4, "last": None}]
        or renewal["cuts"] != replacement["cuts"]
        or expiry["observed_renewal_revision"] != renewal["renewal_revision"]
        or expiry["renewal_revision"] is not None
        or expiry["cuts"]
    ):
        sys.exit("The storage trace differed from the fixture's durable session coverage or expiry.")
    local = [row for row in rows if "slot_sequence" in row]
    if [row["event"] for row in local] != [
        "reclamation_local_admit", "reclamation_io_begin", "reclamation_local_close",
        "reclamation_io_drain", "reclamation_local_drop",
    ]:
        sys.exit("The storage trace differed from the fixture's local slot drainage.")
    if (
        any(row["database"] != updates[0]["database"] for row in local)
        or any(row["session"] != registration["identity"] for row in local)
        or len({row["slot_sequence"] for row in local}) != 1
        or local[0]["cut"] != 2
        or not local[1]["seq"] < updates[3]["seq"] < local[2]["seq"]
    ):
        sys.exit("The storage trace differed from the fixture's admitted slot and cut.")
    return expiry, replacement["renewal_revision"]


def main():
    root = Path(__file__).resolve().parents[4]
    verification = root / "verification/rtdb"
    if os.environ.get("BIJECTION_LOCAL_EXECUTION") != "owner-authorized":
        sys.exit("Run this storage check with the owner-authorized build guard.")
    heavy = os.environ.get("RTDB_HEAVY", str(Path.home() / "code/lk-kernel-wave/heavy.sh"))
    lake = os.environ.get("RTDB_LAKE", str(Path.home() / ".elan/bin/lake"))
    lean = f"+{os.environ.get('RTDB_LEAN_TOOLCHAIN', 'leanprover/lean4:v4.35.0')}"

    deletion = capture(
        root, heavy, "delete_granted_retires_late_bytes_without_deleting_an_equal_allocation",
    )
    trim = capture(root, heavy, "ledger_trim_witnesses_require_a_committed_cover_and_the_exact_source")
    sessions = capture(root, heavy, "ledger_native_trace_captures_session_coverage_expiry_and_drain")
    expiry, old_renewal = session_expiry(sessions)
    first_delete = next(
        (row for row in deletion if row["event"] == "reclamation_delete_confirmed"), None,
    )
    if first_delete is None:
        sys.exit("The storage test emitted no confirmed provider deletion.")

    committed_trims = [
        row for row in trim
        if row["event"] == "reclamation_cas"
        and row.get("change") in {"trim_replica", "trim_source"}
        and row["outcome"] == "committed"
    ]
    expected_floors = [
        {"replica": {"through": 2}},
        {
            "source": {
                "identity": {"kind": "external", "id": "source"},
                "through": {"time": 20, "ordinal": 0},
            },
        },
    ]
    if [row.get("trim") for row in committed_trims] != expected_floors:
        sys.exit("The storage trace differed from the fixture's committed trim floors.")
    replica = committed_trims[0]

    subprocess.run(
        [heavy, lake, lean, "build", "RTDB.Reclaim.Native", "RTDB.Reclaim.Trace"],
        cwd=verification, check=True,
    )
    launcher = root / "rust/crates/reclaim/qualification/TraceMain.lean"
    checker = [
        heavy, lake, lean, "env", "lean", "--run", str(launcher), "--native",
    ]
    with tempfile.TemporaryDirectory(prefix="rtdb-reclaim-trace-") as directory:
        provider_path = Path(directory) / "provider.jsonl"
        check_trace(checker, verification, provider_path, deletion)
        first_delete["grant"]["digest"] = "0" * 64
        check_trace(
            checker, verification, provider_path, deletion,
            "provider effect precedes its exact grant observation",
        )

        trim_path = Path(directory) / "trim.jsonl"
        check_trace(checker, verification, trim_path, trim)
        replica["trim"]["replica"]["through"] = replica["head"] + 1
        check_trace(
            checker, verification, trim_path, trim,
            "replica trim regresses or exceeds the applied head",
        )

        session_path = Path(directory) / "session.jsonl"
        check_trace(checker, verification, session_path, sessions)
        expiry["observed_renewal_revision"] = old_renewal
        check_trace(
            checker, verification, session_path, sessions,
            "session expiry compares an old renewal",
        )


if __name__ == "__main__":
    main()
