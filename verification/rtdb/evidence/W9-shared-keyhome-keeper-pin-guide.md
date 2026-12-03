# W9 shared-keyhome-keeper-pin-guide

- SHA: `aea99a10d74b9e26eba663726cd0cec0daf3baa1`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 53.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import re
import subprocess

source = "b93217c16a8198d8709720b5d15a823bd5255271"
pin = "dda679a9916bc8c6c0daa030e6fe81e41c181e22"
docs = [Path(path).read_text() for path in ["dev/doc/rtdb-kernel-guarantees.adoc", "verification/PROGRAMME.md"]]
assert all(source in doc and pin[:8] in doc for doc in docs)
lock = Path("rust/Cargo.lock").read_text()
packages = ("journal-contract", "journal-history", "keyhome", "logkeeper")
for package in packages:
    blocks = [block for block in lock.split("[[package]]") if f"name = \"{package}\"" in block]
    assert len(blocks) == 1 and f"&rev={pin}" not in blocks[0]
    assert f"?rev={pin}#{pin}" in blocks[0], package
assert not Path("rust/crates/keyhome/Cargo.toml").exists()
logkeeper = Path.home() / "code/logkeeper"
contract = subprocess.check_output(["git", "-C", logkeeper, "show", f"{pin}:contract/src/next/log/mod.rs"], text=True)
assert "RootBasis::Fork { parent, from, cap }" in contract
fork = Path("rust/crates/db/src/multi/fork.rs").read_text()
assert "RootBasis::Fork { parent: self.parent.clone(), prev:" in fork
caller = Path("rust/crates/server/src/multi.rs").read_text()
assert re.search(r"KeyHomeJournalKeys::new\(\s*crate::resources::domain_epoch_keys\(settings\).await\?, domain.as_str\(\)", caller)
subprocess.run(["git", "merge-base", "--is-ancestor", source, "origin/main"], check=True)
subprocess.run(["git", "-C", logkeeper, "merge-base", "--is-ancestor", pin, "origin/main"], check=True)
print("Checked all shared pins, the removed local package, and the still-open fork and epoch caller bindings.")'` (.): exit 0

Result: PASS
