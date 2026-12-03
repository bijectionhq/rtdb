# W2 publication-keyring-read-dependency

- SHA: `0f0a608c75b465325082e8460584ccf90a75fd2b`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 66.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-storage --features= --lib -- units_are_sealed_at_rest_under_their_publication_and_open_by_range_while_control_objects_pass_through a_tampered_header_another_object_key_another_keyring_or_a_truncation_is_refused a_cached_unit_checks_plaintext_and_sealed_digests a_punctured_objects_units_refuse_as_erased_once_the_keyring_lease_ends` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101
