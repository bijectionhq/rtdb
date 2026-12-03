# W3 allium-reclamation-landed

- SHA: `b264eff2ab070f7fab5f5d7665a7d61dd5333503`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 33.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w3-skills.nxoPtC/draft/compare-gc-allium.py /tmp/r-w2-allium-skills.KwYDwn/allium f915d353ce74d817016e798a058cb625aaa5c3d7` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check f915d353ce74d817016e798a058cb625aaa5c3d7 HEAD -- dev/doc/gc.allium dev/doc/block-gc.allium` (.): exit 0

- Applied [Allium weed](https://github.com/juxt/allium/blob/7f615cef94a189bc4153b3f510517a71220d5fe2/skills/weed/SKILL.md) to the landed collection and recovery contracts.
- Reviewed the rooted collection contract against the writer lock, applied mirror, provider confirmation and settlement in the collector shell in `rust/crates/maintenance/src/gc.rs`.
  The live classic path continues to implement the age-based clauses during migration.
- The session, ordered hold, recovery and trim clauses follow the authenticated comparisons in `rust/crates/storage/src/reclaim/ledger/authenticated.rs` and the slot lifecycle in `rust/crates/storage/src/reclaim/roots.rs`.
  The configuration clause follows the field inventory in `rust/crates/config/src/inventory.rs`.
- Allium CLI 3.7.2 reported no new `check` diagnostics against the baseline immediately before the GC spec update `ad29f247c8`.
  The comparison substitutes only the two GC files and keeps their imports at the landed SHA.
  The two `check` runs and the landed-only `analyse` run exited 1 with inherited diagnostics.
  The two diagnostics in `gc.allium` concern the undeclared legacy `Instant` and the existing trigger for `RetireDueTables`.
  `block-gc.allium` had no diagnostics.
  The analyzer reported zero process findings for both files.

Result: PASS
