"""check.py: the crate-graph checks the pre-push lint runs, over one load of the workspace source.

usage: check.py   (exit 1 when any check fails; each check prints its own findings)
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import json
import cg, cyclegate, ideal, persisted, purity, sealed, stalerefs

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
meta = cg.workspace_meta(REPO)
_, root, crates = cg.load(meta)
failed = 0
failed |= persisted.main(['--check'], loaded=(root, crates))
failed |= stalerefs.main(['--repo', REPO, '--check'], loaded=(root, crates))
failed |= purity.main(['--check'], loaded=(root, crates))
failed |= sealed.main(['--check'], loaded=(root, crates))
failed |= cyclegate.main([], loaded=(root, crates))
failed |= ideal.check_main(json.load(open(meta)))
sys.exit(failed)
