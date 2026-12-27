"""Run the crate-graph checks over one load of the manifests and workspace source."""

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cg
import cyclegate
import error_codes
import ideal
import kernel_vocabulary
import meta_from_manifests
import persisted
import production_features
import purity
import root_entrypoints
import sealed
import stalerefs

REPO = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--meta", type=Path, help="use this workspace metadata instead of reading manifests")
    args = parser.parse_args()
    meta = json.loads(args.meta.read_text()) if args.meta else meta_from_manifests.metadata(REPO)
    loaded = cg.load(meta)[1:]
    failed = persisted.main(["--check"], loaded=loaded)
    failed |= cyclegate.main([], loaded=loaded)
    failed |= ideal.check_main(meta)
    failed |= root_entrypoints.check(meta, REPO)
    failed |= production_features.check(meta)
    failed |= kernel_vocabulary.check(REPO)
    failed |= error_codes.main(["--check"], loaded=loaded)
    failed |= stalerefs.main(["--repo", str(REPO), "--check"], loaded=loaded)
    failed |= purity.main(["--check"], loaded=loaded)
    failed |= sealed.main(["--check"], loaded=loaded)
    return failed


if __name__ == "__main__":
    sys.exit(main())
