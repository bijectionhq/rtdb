# W9 head-register-and-name-guide

- SHA: `c79dfc8ae146ec94114f8f8b2d5331c30ba30598`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 51.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess
def source(name): return Path(name).read_text()
subprocess.run(["git", "merge-base", "--is-ancestor", "9d55bb77a2f6d9b5a745bd466da204a253b6d114", "HEAD"], check=True)
lifecycle = source("rust/crates/multi/src/cell/lifecycle.rs")
create = lifecycle.split("pub async fn create(", 1)[1].split("pub async fn end_unbound", 1)[0]
assert create.index("self.own.create") < create.index("self.bind(name, db)") < create.index("self.head(db)")
drop = lifecycle.split("pub async fn drop_name(", 1)[1].split("pub async fn end(", 1)[0]
assert drop.index("self.end(db)") < drop.index("self.unbind(name, db)")
abandon = lifecycle.split("pub async fn end_unbound", 1)[1].split("pub async fn wake", 1)[0]
assert abandon.index("self.registers.name") < abandon.index("let turn = self.turn(db)") < abandon.index("Next::End")
assert "Arc::new(Unshipped)" in source("rust/crates/multi/src/cell.rs")
assert Path("dev/doc/control-plane-cutover.md").is_file()
print("Checked the new name and head ordering, native wiring status and the orphan cleanup boundary")'` (.): exit 0

Result: PASS
