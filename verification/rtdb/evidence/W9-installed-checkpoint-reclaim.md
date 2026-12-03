# W9 installed-checkpoint-reclaim

- SHA: `959e238249b27798e0a4889014e57d4990dedfce`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 65.4
- java: openjdk version "21.0.13" 2026-10-20 LTS OpenJDK Runtime Environment Temurin-21.0.13+9 (build 21.0.13+9-LTS) OpenJDK 64-Bit Server VM Temurin-21.0.13+9 (build 21.0.13+9-LTS, mixed mode, sharing)
- tlc: release 1.7.4 (sha256 936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import json,subprocess; manifest=Path("verification/cases/tla-InstalledCheckpoint.json"); prior=json.loads(subprocess.check_output(["git","show","959e238249^:"+str(manifest)])); routes=json.loads(manifest.read_text()); names=[case["name"] for case in prior["cases"] if case["tool"]=="tlc"]; assert [case["name"] for case in routes["cases"]]==names and len(names)==4; assert routes["defaults"]["tool"]=="tlc" and all(Path(case["config"]).is_file() for case in routes["cases"]); assert not any(Path("verification/tla").glob("InstalledCheckpoint.*")); print("All four original installed-checkpoint cases are registered against the replacement profiles")'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.local/share/mise/installs/java/temurin-21/bin/java -cp /Users/sachaichbiah/cycle3/tools/formal/tla-1.7.4/tla2tools.jar tlc2.TLC -workers 2 -metadir /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-tlc-_ylbu5gs -config verification/tla/RTDBReclaim-residence-retirement.cfg verification/tla/RTDBReclaim.tla` (.): exit 1 (TLC did not complete exploration; process exit -15)

Result: FAIL — TLC did not complete exploration

W9 stopped its queued duplicate before TLC started after W3 published the clean baseline, omitted-checkpoint control and collection witness on identical inputs. [W3 residence retirement gate](W3-residence-retirement-landed.md).
The structural scan and four preserved case names passed in this run.
