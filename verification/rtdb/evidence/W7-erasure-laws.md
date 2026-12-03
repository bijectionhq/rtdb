# W7 erasure-laws

- SHA: `1006eab1ffe3ff71f74863db7bca09bc4d60da30`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.8
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/tlc-slot.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Erase` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-evidence/verification/rtdb/audit_axioms.py --module RTDB.Erase` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/tlc-slot.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-jb3tsk6v -config verification/tla/RTDBErase.cfg verification/tla/RTDBErase.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/tlc-slot.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-pd6i0k1u -config verification/tla/RTDBEraseNC32.cfg verification/tla/RTDBErase.tla` (.): exit 0 (observed Invariant NoLateDisclosure is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/tlc-slot.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-gca5_jdx -config verification/tla/RTDBEraseNC33.cfg verification/tla/RTDBErase.tla` (.): exit 0 (observed Invariant NoLateDisclosure is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/tlc-slot.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-y24btppk -config verification/tla/RTDBEraseForgetOnRestart.cfg verification/tla/RTDBErase.tla` (.): exit 0 (observed Invariant NoLostCleanup is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/tlc-slot.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-qxok724z -config verification/tla/RTDBEraseGrantBeforeClip.cfg verification/tla/RTDBErase.tla` (.): exit 0 (observed Invariant KeySafe is violated; process exit 12)

Result: PASS

The model gate ran inside one heavy.sh slot with TLC commands executed serially.

- TLC reported 193,905 distinct states and 0 queued states.
- TLC reported 193905 distinct states and 0 queued states.
- TLC reported 30065 distinct states and 11230 queued states.
- TLC reported 22700 distinct states and 8780 queued states.
- TLC reported 106 distinct states and 70 queued states.
- TLC reported 15 distinct states and 11 queued states.
