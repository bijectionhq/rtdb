# W2 protobuf-wire-port-landed

- SHA: `210aca7b98582ed50fa9cb8bc3cfe07734b2c834`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 49.1
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-format --features= --lib --test xtdb_refusal -- prost_port xtdb_reads_these_exact_bytes an_extension_replica_record_fails_xtdbs_parser an_extension_source_record_takes_a_header` (rust): exit 0
  - Tests passed: 4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/r-w2-protobuf-port.wOalzI/verification/rtdb/run_area.py protobuf_wire_port` (.): exit 0

Result: PASS
