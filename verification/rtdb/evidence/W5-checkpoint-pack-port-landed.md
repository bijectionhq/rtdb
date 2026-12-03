# W5 checkpoint-pack-port-landed

- SHA: `76717cebaa961f1a09c3cc5de6706b85856f2d12`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.4
- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-p3sd4cnm -config verification/tla/RTDBCompactionPackEvidence.cfg verification/tla/RTDBCompaction.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-7dl4iohn -config verification/tla/RTDBCompactionPackEvidenceHeld.cfg verification/tla/RTDBCompaction.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-q2vsuvtq -config verification/tla/RTDBCompactionPackEvidence_control_staged.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (observed Invariant CheckRequiresStoredPack is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-hd57lcsp -config verification/tla/RTDBCompactionPackEvidence_control_cached.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (observed Invariant CheckRequiresStoredPack is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-u2pj_kui -config verification/tla/RTDBCompactionPackEvidence_control_collection.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (observed Invariant SubmitRequiresStoredPack is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-scet14ey -config verification/tla/RTDBCompactionPackEvidence_control_witness.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (observed Invariant NeverSubmitsStoredPack is violated; process exit 12)

Result: PASS
