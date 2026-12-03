# W3 keyring-provider-lease-cutoff-format-retry-landed

- SHA: `5ccdf53dc7f8e463ff7bce7ecddd6c30a60d03b4`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 43.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 5968711e0f HEAD -- rust/crates/storage/src/sealing/plaintext_cache.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import subprocess; path="rust/crates/storage/src/sealing/keyrings.rs"; left,right=(subprocess.check_output(["git","show",f"{ref}:{path}"],text=True) for ref in ("5968711e0f","HEAD")); start="    pub async fn lease("; end="    /// Punctures every page"; tests="#[cfg(test)]"; assert left.split(start,1)[1].split(end,1)[0] == right.split(start,1)[1].split(end,1)[0]; assert left.split(tests,1)[1] == right.split(tests,1)[1]'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh cargo test --locked -p rtdb-storage --features=remote --lib -- keyrings plaintext_cache` (rust): exit 0
  - Tests passed: 12

Result: PASS
