# W9 replication-control-anchors

- SHA: `4ee6a991c16a78e2152135456fca71c3619f0da6`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 30.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import ast
from pathlib import Path
functions = {node.name: node for node in ast.parse(Path("verification/run.py").read_text()).body if isinstance(node, ast.FunctionDef)}
boundary = functions["verify_replica_boundary"]
anchor, = [ast.literal_eval(node.value) for node in boundary.body if isinstance(node, ast.Assign)
           and any(isinstance(target, ast.Name) and target.id == "anchor" for target in node.targets)]
driver = Path("rust/crates/replication/src/driver.rs").read_text()
assert driver.count(anchor) == 1
assert driver.index(anchor) < driver.index("self.fence.admit_record(record)?")
receipts = functions["verify_trie_removal_readback"]
mutation, = [node for node in ast.walk(receipts) if isinstance(node, ast.Call)
             and isinstance(node.func, ast.Name) and node.func.id == "replace_once"]
token = ast.literal_eval(mutation.args[1])
catalog = Path("rust/crates/replication/src/driver/catalog_apply.rs").read_text()
assert catalog.count(token) == 1
assert catalog.index(token) > catalog.index("self.partition.delete_tries(&deletions)")
print("Both native controls select one production anchor")'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/run.py --check-case-list` (.): exit 0

Result: PASS
