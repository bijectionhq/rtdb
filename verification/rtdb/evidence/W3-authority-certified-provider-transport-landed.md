# W3 authority-certified-provider-transport-landed

- SHA: `e2c58dc2cc9686c2b2edf8c8ea59a05cfa5b14d4`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.6
- java: Picked up JAVA_TOOL_OPTIONS: -Xmx1500m -XX:+UseParallelGC openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w3-held-area-slot.kEZ9VpPq/check-held /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-enh1jtlm -config verification/tla/RTDBReclaim-authority-composition.cfg verification/tla/RTDBReclaim.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w3-held-area-slot.kEZ9VpPq/check-held /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-czqeuxko -config verification/tla/RTDBReclaim-authority-composition-dispose-held-read.cfg verification/tla/RTDBReclaim.tla` (.): exit 0 (observed Invariant ClosedAfterDrain is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w3-held-area-slot.kEZ9VpPq/check-held /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-zekji674 -config verification/tla/RTDBReclaim-authority-composition-drop-io-root.cfg verification/tla/RTDBReclaim.tla` (.): exit 0 (observed Invariant CertifiedIoRetained is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w3-held-area-slot.kEZ9VpPq/check-held /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-htwdksxw -config verification/tla/RTDBReclaim-authority-composition-floor-ignores-transport.cfg verification/tla/RTDBReclaim.tla` (.): exit 0 (observed Invariant FloorKeepsHeldCatalogs is violated; process exit 12)

Result: PASS
