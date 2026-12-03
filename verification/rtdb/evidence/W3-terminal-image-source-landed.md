# W3 terminal-image-source-landed

- SHA: `d026f27bdc81a79483f4ee30fe8a6b941559822c`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 28.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import hashlib, sys; assert all(hashlib.sha256(Path(p).read_bytes()).hexdigest() == h for p, h in zip(sys.argv[1::2], sys.argv[2::2], strict=True))' rust/crates/storage/src/reclaim/image.rs 1b424b2cb12afb5dab31cf2934f10a29fca4102c9894ee46223625d925cc203a rust/crates/reclaim/src/image.rs 3caba942e0db4f1c4b6c1679cb78fb786b09f2739ca38adeadb26767f4f42654 rust/crates/reclaim/src/disposal.rs 3c251658bf36fa16f09548bc28c1907c934ac9c537f49d8106c84b887494ba21 rust/crates/reclaim/src/lib.rs 26d5e7267a94eb35548d251bd39ed308dc1b02cf9f2dc42c50aeec63b148bda6` (.): exit 0

Result: PASS
