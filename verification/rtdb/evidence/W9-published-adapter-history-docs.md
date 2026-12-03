# W9 published-adapter-history-docs

- SHA: `bd5a03beb0bce1c09df141760e295812476e9fca`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 47.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

programme = Path("verification/PROGRAMME.md").read_text()
assert "ChangesRestored restored = 3;" in Path("rust/proto/rtdb.adapter.v1.proto").read_text()
assert "The canonical RTDB proto uses" in programme
assert "../rust/crates/journal-logkeeper/src/proof.rs)" not in programme
subprocess.run(["git", "cat-file", "-e", "f0dec68f4b6a17af27abc8fc018a93588ac3d400:rust/crates/journal-logkeeper/src/proof.rs"], check=True)
assert "collect_db" in Path("rust/crates/db/src/domain/collection.rs").read_text()
assert "Head-anchored inclusion" in Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
for revision in ("396a8616d810bbb979a8feda6e9fe965ad1e465b", "362cd1f7e99f5ca3c29466930892329811f4d550"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
for repo, revision, path in (
    ("logkeeper", "71f950dc0b525a6206dcf3d55199361ea9b853bd", "history/src/proof.rs"),
    ("bijection", "cf007df22986525508194f2929712ed6501f08f1", "llm-wiki/raw/2026-12-03-rtdb-logkeeper-endgame-ideal/ADAPTER-REPLY.md"),
):
    subprocess.run(["git", "-C", str(Path.home() / "code" / repo), "cat-file", "-e", f"{revision}:{path}"], check=True)
print("Published restore field, pinned historical verifier, lineage collector and head-anchored proof references resolve.")
'` (.): exit 0

Result: PASS
