# W5 S18-tla-landed

- SHA: `2d83d1d0a691219d06c892f7f1963fd729dbd30e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 34.5
- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/tlc-slot.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-utu3mlsn -config verification/tla/RTDBCompaction.cfg verification/tla/RTDBCompaction.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/tlc-slot.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-vderolo3 -config verification/tla/RTDBCompactionBacklog.cfg verification/tla/RTDBCompactionBacklog.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/tlc-slot.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-cyko79_t -config verification/tla/RTDBCompaction_control_admission.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (observed Invariant NoGrantedInCatalog is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/tlc-slot.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-s5zzuxbg -config verification/tla/RTDBCompaction_control_metadata.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (observed Invariant PublishedOutputReadable is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/tlc-slot.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-dxz0d6dj -config verification/tla/RTDBCompaction_control_erase.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (observed Invariant ErasureFresh is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/tlc-slot.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-r_hr8ccv -config verification/tla/RTDBCompactionBacklog_control_service.cfg verification/tla/RTDBCompactionBacklog.tla` (.): exit 0 (observed Invariant BacklogBound is violated; process exit 12)

Result: PASS

The model gate ran inside one heavy.sh slot with TLC commands executed serially.

- TLC reported 6,613 distinct states and 0 queued states.
- TLC reported 6613 distinct states and 0 queued states.
- TLC reported 32 distinct states and 0 queued states.
- TLC reported 32 distinct states and 0 queued states.
- TLC reported 826 distinct states and 304 queued states.
- TLC reported 119 distinct states and 72 queued states.
- TLC reported 683 distinct states and 282 queued states.
- TLC reported 20 distinct states and 9 queued states.
