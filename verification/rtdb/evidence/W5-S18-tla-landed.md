# W5 S18-tla-landed

- SHA: `48d0a9cf1d174fc5df6e7ca6913d0aae137af667`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 77.8
- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-7lny_4cl -config verification/tla/RTDBCompaction_control_admission.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (observed Invariant NoGrantedInCatalog is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-lan2682h -config verification/tla/RTDBCompaction_control_metadata.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (observed Invariant PublishedOutputReadable is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-6bsjc3s7 -config verification/tla/RTDBCompaction_control_erase.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (observed Invariant ErasureFresh is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-ujb29b_n -config verification/tla/RTDBCompactionBacklog_control_service.cfg verification/tla/RTDBCompactionBacklog.tla` (.): exit 0 (observed Invariant BacklogBound is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-d6er1cvd -config verification/tla/RTDBCompaction.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (baseline at `a3211d6aa72fa18635cb86d62318ca0385649e5c`; 6613 distinct states explored)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-1omm7yoz -config verification/tla/RTDBCompactionBacklog.cfg verification/tla/RTDBCompactionBacklog.tla` (.): exit 0 (baseline at `a3211d6aa72fa18635cb86d62318ca0385649e5c`; 32 distinct states explored)

Result: PASS

The baseline model, configuration, runner, and tool pins were unchanged at the control-run revision.
