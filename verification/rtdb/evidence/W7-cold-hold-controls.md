# W7 cold-hold-controls

- SHA: `2c7122dfa2bcf70edc5d676d2bdb62c95f31e43d`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 84.0
- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w7-per-command-heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-qskpq4z7 -config verification/tla/RTDBEraseDestroyBeforeColdHold.cfg verification/tla/RTDBErase.tla` (.): exit 0 (observed Invariant ColdHoldReadable is violated; process exit 12)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w7-per-command-heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-zoxky1qa -config verification/tla/RTDBEraseNC32.cfg verification/tla/RTDBErase.tla` (.): exit 0 (observed Invariant NoLateDisclosure is violated; process exit 12)

Result: PASS

The standalone baseline at the same SHA completed with 193,905 distinct states and no errors. The model also completed its temporal property check.
The early-destruction witness renews the lease at time 3 and destroys the old generation at time 3, while the confirmed deadline is 5 and the old root remains held.
The composite preflight stopped before exploration because `RTDB.tla:56` passes one argument to the two-argument `Compacting!Allocate` introduced by `c8ecdab219`.

Standalone input blobs at the tested SHA.

- `verification/rtdb/gate.py` `1370fe20c63f807b13bf6d054337e598dc0a98a0`
- `verification/rtdb/tools.env` `fe4ade9c73d41b7bf57ecf6d970565ccb98606fe`
- `verification/tla/RTDBErase.cfg` `b7c0d41fd1de922c93219f84c5bf1600cfd48bb3`
- `verification/tla/RTDBErase.tla` `12db86b6625a53abe77f6c957c2e76d9edabf8c3`
- `verification/tla/RTDBEraseDestroyBeforeColdHold.cfg` `16c34260b3b09a6eb9d9fb3f15ecdaf70cd7d9b7`
- `verification/tla/RTDBEraseNC32.cfg` `b6506610093d3628e4c3b290849d8ee7623b6e4b`
