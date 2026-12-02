# EG-W1 4-config

- SHA: `10e8e20168fd9d6f80dd51164261ab4b27a8d247`
- Host: `sachas-mini-2.home`
- Range: `63e0ef437a^..63e0ef437a`
- Worktree changes: none
- free_disk_gib: 55.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 -c 'import os
import subprocess

result = subprocess.check_output(
    ["cargo", "-Zunstable-options", "config", "get", "build.rustflags"],
    cwd="rust", env=os.environ | {"RUSTC_BOOTSTRAP": "1"}, text=True,
)
print(result, end="")
assert result.strip() == '"'"'build.rustflags = ["--cfg", "tokio_unstable"]'"'"'
'` (.): exit 0

Result: PASS
