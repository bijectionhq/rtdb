# W3 canonical-abi-adapter-submit-refresh

- SHA: `07cbb4ab203f1fb598fed61f0ac1d3961dcaf054`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-adapter --features=` (rust): exit 0

Result: PASS

The five-package dependent check on `f3370b56ce` included the Node owner’s Arc-budget correction.
The only Rust changes from that candidate to `07cbb4ab20` are the Adapter files in `4ab5c8e6b8`.
The rebase to `99f997ab14` keeps the Rust tree, Cargo inputs and Verus paths byte-identical.
The ABI diff has stable patch ID `14942ae69c2d8d7f5f6dc04047b9a9f2670131b4` on all three revisions.
The Node correction is a separate owner commit below the ABI in each preview.
