# W3 residence-logical-floor-landed

- SHA: `152029c44513053bbf045c29c2a19dc9816bd00a`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 73.2
- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-uzs0qisw -config verification/tla/RTDBReclaim-residence-logical-floor.cfg verification/tla/RTDBReclaim.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-m4cxoegn -config verification/tla/RTDBReclaim-residence-logical-floor-held-witness.cfg verification/tla/RTDBReclaim.tla` (.): exit 0 (observed Action property NeverAdvancesFloorWithHeldReader is violated; process exit 13)

Result: PASS
