"""Check the certificate launcher with the Logkeeper statement hash domain."""

from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import tempfile


def main(lean):
    launcher = Path(__file__).with_name("CertificateMain.lean")
    command = [*lean, "--run", str(launcher)]
    statement = bytes([21, 22])
    authority = {"stream": "journal", "epoch": 3, "ensemble": [7] * 32, "through": 6,
                 "decision": list(sha256(b"rtdb.logkeeper/decision/v1\0" + statement).digest())}
    installed = {"event": "certified-decision", **authority, "statement": list(statement),
                 "predecessor": 2, "prefix_digest": [8] * 32, "predecessor_digest": [9] * 32,
                 "quorum": 2, "roster": ["one", "three", "two"], "voters": ["one", "two"],
                 "installers": ["one", "three"]}
    read = [{"event": kind, **authority, "invocation": [1] * 16}
            for kind in ("certified-read-index", "certified-catalog-capture", "certified-answer")]
    with tempfile.TemporaryDirectory(prefix="rtdb-native-certificate-") as temporary:
        scratch = Path(temporary)
        witness, observations = scratch / "installed.jsonl", scratch / "read.jsonl"
        observations.write_text("\n".join(map(json.dumps, read)) + "\n")
        for statement, code, message in (
            ([21, 22], 0, "Checked 4 observations (certified answers 1)"),
            ([21, 23], 1, "the portable statement belongs to another prefix"),
        ):
            witness.write_text(json.dumps(installed | {"statement": statement}) + "\n")
            result = subprocess.run([*command, str(observations), str(witness)], capture_output=True,
                                    text=True, timeout=30)
            output = result.stdout if code == 0 else result.stderr
            if result.returncode != code or output.strip() != message:
                raise ValueError(f"statement {statement}: {result.stdout}{result.stderr}")
            print(f"statement {statement}: exit {code} at {message}")
        observations.write_text('{"event":"local-admit"}\n')
        result = subprocess.run([*command, str(observations)], capture_output=True, text=True, timeout=30)
        if result.returncode != 1 or result.stderr.strip() != "no certificate, read, or quorum observations":
            raise ValueError(f"unrelated observations: {result.stdout}{result.stderr}")
        print("unrelated observations: exit 1")


if __name__ == "__main__":
    main(sys.argv[1:] or ["lean"])
