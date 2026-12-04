"""check.py: the crate-graph checks the pre-push lint runs, over one load of the workspace source.

usage: check.py   (exit 1 when any check fails; each check prints its own findings)
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg, persisted, purity, stalerefs

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_, root, crates = cg.load(cg.workspace_meta(REPO))
failed = 0
failed |= persisted.main(['--check'], loaded=(root, crates))
failed |= stalerefs.main(['--check'], loaded=(root, crates))
failed |= purity.main(['--check'], loaded=(root, crates))
sys.exit(failed)
