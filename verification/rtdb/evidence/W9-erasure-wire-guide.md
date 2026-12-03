# W9 erasure-wire-guide

- SHA: `69b929030fa47f2860f6f06c3ea49b39b8d4a4ec`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 38.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import re; storage = Path("rust/crates/storage/src/error.rs").read_text(); pgwire = Path("rust/crates/pgwire/src/error.rs").read_text(); flight = Path("rust/crates/flight-sql/src/v1/error.rs").read_text(); guide = Path("verification/PROGRAMME.md").read_text(); assert '"'"'Error::UnitErased { key, generation } => (Category::Forbidden, "rtdb/unit-erased"'"'"' in storage; assert '"'"'if error.code == "rtdb/erasure-pending" { return ("40001", false); }'"'"' in pgwire and re.search(r'"'"'AnomalyCategory::Forbidden => [^\n]+_ => "42501"'"'"', pgwire); assert '"'"'(Native::Busy, "rtdb/erasure-pending", Code::ResourceExhausted)'"'"' in flight and '"'"'(Native::Forbidden, "rtdb/unit-erased", Category::Forbidden, Code::PermissionDenied)'"'"' in flight; assert '"'"'("rtdb/erasure-pending", Some(100))'"'"' in flight and '"'"'("rtdb/unit-erased", None)'"'"' in flight; assert "SQLSTATE `40001`" in guide and "SQLSTATE `42501`" in guide; print("Checked the permanent and retryable erasure status targets in storage, pgwire and Flight SQL")'` (.): exit 0

Result: PASS
