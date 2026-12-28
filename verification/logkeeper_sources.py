"""Read the pinned Logkeeper contract and cluster without using a working tree."""

import os
from pathlib import Path
import re
import subprocess


def keeper_sources(root, contract):
    """Read the exact Git tree composed by the cell, independent of the checkout of Logkeeper."""
    revision, module, iam = contract["revision"], contract["module_path"], contract["iam"]
    if (not re.fullmatch("[0-9a-f]{40}", revision) or module != "deploy/terraform/logkeeper-cluster"
            or iam != "contracts/keeper-storage-rights.json"):
        raise ValueError("invalid Logkeeper pin in contracts/topology.json")
    cargo = Path(os.environ.get("CARGO_HOME") or Path.home() / ".cargo")
    repos = [root / "verification/rtdb/.lake/packages/logkeeper", *sorted((cargo / "git/db").glob("logkeeper-*"))]
    if os.environ.get("LOGKEEPER_OBJECTS"):
        repos.insert(0, Path(os.environ["LOGKEEPER_OBJECTS"]))
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    for repo in repos:
        if not repo.is_dir():
            continue
        tree = subprocess.run(["git", "ls-tree", "--name-only", revision, "--", module + "/", iam],
                              cwd=repo, env=env, capture_output=True, text=True)
        if tree.returncode or not tree.stdout:
            continue
        return {path: subprocess.check_output(["git", "show", f"{revision}:{path}"], cwd=repo, env=env, text=True)
                for path in tree.stdout.splitlines() if path.endswith(".tf") or path in (iam, module + "/keeper.sh")}
    raise ValueError(f"set LOGKEEPER_OBJECTS to a Git repository containing {revision}")
