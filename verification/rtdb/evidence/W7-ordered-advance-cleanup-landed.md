# W7 ordered-advance-cleanup-landed

- SHA: `5e9acb429ac05592f9a30b5f21dceb9959de3926`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 33.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 486cbf8a38 HEAD -- verification/tla/RTDBErase.tla verification/tla/RTDBErase.cfg verification/tla/RTDBEraseNC32.cfg verification/tla/RTDBEraseForgetOnAdvance.cfg verification/rtdb/tools.env verification/rtdb/gate.py` (.): exit 0

Result: PASS

## TLC baseline and controls

TLC ran on clean `486cbf8a38b04c600bea23196e0eea082546f435`, with the same model, configurations and gate tooling as the landed revision.

- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w7-per-command-heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-dx6y4tr4 -config verification/tla/RTDBErase.cfg verification/tla/RTDBErase.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w7-per-command-heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-qgnhb0vd -config verification/tla/RTDBEraseForgetOnAdvance.cfg verification/tla/RTDBErase.tla` (.): exit 0 (observed Invariant NoLostCleanup is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w7-per-command-heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-zu6bj6_3 -config verification/tla/RTDBEraseNC32.cfg verification/tla/RTDBErase.tla` (.): exit 0 (observed Invariant NoLateDisclosure is violated; process exit 12)

The baseline explored 326,072 distinct states and verified `EventuallyComplete`.
The advance control violated `NoLostCleanup` at the fifth state when `Advance` removed the confirmed deadline.
NC32 violated `NoLateDisclosure` at the twelfth state after a slow arm was confirmed.

The landed inputs have these Git object IDs.

- `verification/tla/RTDBErase.tla` at `89f3ccfd791259d5486494802ea75286746ca240`
- `verification/tla/RTDBErase.cfg` at `b7c0d41fd1de922c93219f84c5bf1600cfd48bb3`
- `verification/tla/RTDBEraseNC32.cfg` at `b6506610093d3628e4c3b290849d8ee7623b6e4b`
- `verification/tla/RTDBEraseForgetOnAdvance.cfg` at `3693e55c0c11593cc330a0856bf7d69803ebfb3a`
