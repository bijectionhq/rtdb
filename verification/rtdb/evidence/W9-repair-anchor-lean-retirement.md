# W9 repair-anchor-lean-retirement

- SHA: `ac1d4a5dc48154fcc0ded6fd5d10bf144ea25851`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 82.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import csv, json
from pathlib import Path
with Path("verification/rtdb/inventory.tsv").open() as source:
    rows = list(csv.DictReader(source, delimiter="\t"))
model = "verification/lean/RepairAnchorRetention.lean"
row, = (row for row in rows if row["path"] == model and row["area"] == "-")
assert row["state"] == "retired" and "1638a73e30" in row["target"] and not Path(model).exists()
cases = Path("verification/cases")
assert not (cases / "lean-RepairAnchorRetention.json").exists()
baseline = (cases / "original-list.txt").read_text().splitlines()
route = json.loads((cases / "tla-RepairAnchorRetention.json").read_text())
assert route["defaults"]["source"] == "verification/tla/RTDBReclaim.tla"
assert len(route["cases"]) == 6 and all(item["name"] in baseline and Path(item["config"]).is_file() for item in route["cases"])
assert sum(line.startswith("# Retired after ports 1638a73e30") and "lean-repair-anchor-retention-" in line for line in baseline) == 2
print("Checked the standalone proof tombstone, two archived Lean routes and six retained TLC routes")'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Reclaim.Log RTDB.Reclaim.Liveness RTDB.Recovery.CoverLedger` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w9-retire-docs/verification/rtdb/audit_axioms.py --module RTDB.Reclaim.Log --module RTDB.Reclaim.Liveness --module RTDB.Recovery.CoverLedger` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-ulvf5bcc -config verification/tla/RTDBReclaim-repair-anchor-retention.cfg verification/tla/RTDBReclaim.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-pchlu3hs -config verification/tla/RTDBReclaim-repair-anchor-retention-stale-pin.cfg verification/tla/RTDBReclaim.tla` (.): exit 0 (observed Invariant RepairSuffixReadable is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-8l_c8n99 -config verification/tla/RTDBReclaim-repair-anchor-retention-ignored.cfg verification/tla/RTDBReclaim.tla` (.): exit 0 (observed Invariant RepairSuffixReadable is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-gloyporb -config verification/tla/RTDBReclaim-repair-anchor-retention-forgotten.cfg verification/tla/RTDBReclaim.tla` (.): exit 0 (observed Invariant RepairDurableAnchor is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-0ir3lfbt -config verification/tla/RTDBReclaim-repair-anchor-retention-unsynced.cfg verification/tla/RTDBReclaim.tla` (.): exit 0 (observed Invariant RepairSuffixReadable is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-cp0ovw7_ -config verification/tla/RTDBReclaim-repair-anchor-retention-reclaim-witness.cfg verification/tla/RTDBReclaim.tla` (.): exit 0 (observed Invariant NeverReclaimsAfterAdvance is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-xn9ie9lm -config verification/tla/RTDBReclaim-repair-anchor-granted-at-restart-witness.cfg verification/tla/RTDBReclaim.tla` (.): exit 1 (expected Invariant NeverDeletesRepairAfterRestart is violated; process exit 13)

Result: FAIL — expected Invariant NeverDeletesRepairAfterRestart is violated
