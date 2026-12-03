from pathlib import Path
import os
import re
import subprocess

root = Path.cwd()
subprocess.run(
    ["git", "merge-base", "--is-ancestor", "HEAD", "origin/main"], cwd=root, check=True
)
status = subprocess.check_output(["git", "status", "--porcelain"], cwd=root, text=True)
if status:
    raise SystemExit("The recorder gate requires a clean landed checkout")

pin = os.environ["W9_LOGKEEPER_PIN"]
command = [
    "cargo", "+1.94.1", "tree", "--locked", "--manifest-path", str(root / "rust/Cargo.toml"),
    "-p", "rtdb-journal-logkeeper", "--no-default-features", "-e", "normal", "--depth", "1",
    "--prefix", "none",
]
tree = subprocess.check_output(command, cwd=root, text=True)
expected = f"logkeeper.git?rev={pin}#{pin[:8]}"
for component in ("journal-contract", "journal-history", "logkeeper"):
    direct = [line for line in tree.splitlines() if line.startswith(f"{component} v")]
    if not direct or any(expected not in line for line in direct):
        raise SystemExit(f"{component} is outside the expected normal Logkeeper pin")
if "60294046" in tree or "serde_json" in tree:
    raise SystemExit("A recorder-only dependency reached the feature-off normal graph")
recorder = root / "rust/crates/journal-logkeeper/src"
paths = [
    recorder / "system_trace.rs",
    recorder / "system_trace/legacy.rs",
    recorder / "system_trace/whole_cell.rs",
]
hooks = re.compile(r"FaultJournal|dst::(Io|Scheduler)|\.inject(?:_at)?\(|on_thread_park|complete_storage")
for path in paths:
    if hooks.search(path.read_text()):
        raise SystemExit(f"The recorder adds a fault hook in {path}")
print("D-NOFX passed with zero recorder fault hooks and a feature-off graph with one Logkeeper pin")
