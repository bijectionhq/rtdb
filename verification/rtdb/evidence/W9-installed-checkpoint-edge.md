# W9 installed-checkpoint-edge

- SHA: `959e238249b27798e0a4889014e57d4990dedfce`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 51.2
- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 79d37a4d85 HEAD -- verification/tla/RTDBReclaim.tla verification/tla/RTDBReclaim-residence-retirement.cfg verification/tla/RTDBReclaim-retirement-forget-checkpoint.cfg verification/tla/RTDBReclaim-retirement-witness.cfg` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-4j27flci -config verification/tla/RTDBReclaim-recovery-omits-shared-edge.cfg verification/tla/RTDBReclaim.tla` (.): exit 0 (observed Invariant AdvertisedRootsReadable is violated; process exit 12)

Result: PASS

The residence baseline, omitted-checkpoint control and collection witness use byte-identical inputs to the clean W3 gate. [W3 residence retirement evidence](W3-residence-retirement-landed.md).
