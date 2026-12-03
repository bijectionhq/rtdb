# W5 publication-tag-port-landed

- SHA: `eb95dbf3f02ef8a7b5fd827b590c6482357b9cbe`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.5
- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-3u59a4g7 -config verification/tla/RTDBCompactionTagIdentity.cfg verification/tla/RTDBCompaction.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-x3a6bwgj -config verification/tla/RTDBCompactionTagIdentityAtomic.cfg verification/tla/RTDBCompaction.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-6ky0onle -config verification/tla/RTDBCompactionTagIdentity_control_tag_only.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (observed Action property TagReplacementSafe is violated; process exit 13)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-5rpnap0d -config verification/tla/RTDBCompactionTagIdentity_control_fresh_name.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (observed Invariant NeverRetiresAndPublishes is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-8dwji06s -config verification/tla/RTDBCompactionTagIdentity_control_exact_replacement.cfg verification/tla/RTDBCompaction.tla` (.): exit 0 (observed Invariant NeverFinishesAfterSameTagReplacement is violated; process exit 12)

Result: PASS
