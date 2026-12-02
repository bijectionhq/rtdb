# W2 checkpoint-portable-link

- SHA: `4ec6393b09cb6c4bc19c7a89e9cc3caab0b90100`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 79.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area certified_checkpoint` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/j31-checkpoint-preview.py --area certified_checkpoint` (.): exit 0

Result: PASS

The active and portable runners both proved `link_same_publication_digest` and passed its axiom audit.
Each runner rejected the Rust and Lean mutations at that theorem.
The preview used the portable runner supplied with W1's `82cd9431fa` switch and the vendored Logkeeper revision `907a3caabf048bf6fe5ebd351efa277d2b75c3fe`.
The temporary preview script was the only untracked gate input.
