# W2 LF15-replay-controls

- SHA: `3d70122928247bd719a9cb1980e6607b724af514`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 107.1
- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-tq3tfvvz -config /tmp/r-w2-fold-tlc.DAskTz/baseline.cfg /tmp/r-w2-fold-tlc.DAskTz/FoldReplayCheck.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-bdybn0n0 -config /tmp/r-w2-fold-tlc.DAskTz/ack.cfg /tmp/r-w2-fold-tlc.DAskTz/FoldReplayCheck.tla` (.): exit 0 (observed Invariant AcknowledgedIsApplied is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-7vbbw37l -config /tmp/r-w2-fold-tlc.DAskTz/trim.cfg /tmp/r-w2-fold-tlc.DAskTz/FoldReplayCheck.tla` (.): exit 0 (observed Invariant RetainedFloorCovered is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-e8ko66k9 -config /tmp/r-w2-fold-tlc.DAskTz/witness.cfg /tmp/r-w2-fold-tlc.DAskTz/FoldReplayCheck.tla` (.): exit 0 (observed Invariant Witness is violated; process exit 12)

Result: PASS
