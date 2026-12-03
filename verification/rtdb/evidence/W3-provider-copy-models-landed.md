# W3 provider-copy-models-landed

- SHA: `62b3f77ce12b469efefb9c3ecca914c471b49335`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.8
- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w3-held-area-slot.kEZ9VpPq/check-held /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-lrz9sua_ -config verification/tla/RTDBReclaim-unversioned-retirement.cfg verification/tla/RTDBReclaim.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w3-held-area-slot.kEZ9VpPq/check-held /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-vlv_uou0 -config verification/tla/RTDBReclaim-checkpoint-copy-evidence.cfg verification/tla/RTDBReclaim.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w3-held-area-slot.kEZ9VpPq/check-held /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-yls8ou_0 -config verification/tla/RTDBReclaim-unversioned-retirement-unfenced-read.cfg verification/tla/RTDBReclaim.tla` (.): exit 1 (expected Invariant DrainBeforeEffect is violated; process exit 1)

Result: FAIL — expected Invariant DrainBeforeEffect is violated
