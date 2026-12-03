# W3 successor-retry-landed

- SHA: `6c4011bd8c9a12f353fc7e7b45714adb703d0333`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 35.3
- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w3-held-area-slot.kEZ9VpPq/check-held /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-5t9gf425 -config verification/tla/RTDBReclaim-retry.cfg verification/tla/RTDBReclaim.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w3-held-area-slot.kEZ9VpPq/check-held /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-cr5l0f6a -config verification/tla/RTDBReclaim-retry-omits-hold.cfg verification/tla/RTDBReclaim.tla` (.): exit 0 (observed Invariant RetainsWhileHeld is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w3-held-area-slot.kEZ9VpPq/check-held /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-n03kgm5k -config verification/tla/RTDBReclaim-retry-only-block-signals.cfg verification/tla/RTDBReclaim.tla` (.): exit 0 (observed Temporal property EventuallyReapsWhenDrained was violated (sole configured property); process exit 13)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w3-held-area-slot.kEZ9VpPq/check-held /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-2ixh6rou -config verification/tla/RTDBReclaim-retry-witness.cfg verification/tla/RTDBReclaim.tla` (.): exit 0 (observed Invariant NeverReapsInSuccessor is violated; process exit 12)

Result: PASS
