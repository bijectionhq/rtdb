# W2 receipt-case-switch

- SHA: `43c49f733fa8bdad6b2296eb4e08153805f302bf`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 70.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w2-fold-receipt.wwbNef/registry.py` (.): exit 0

Result: PASS

Both manifests preserve the legacy case IDs and ordering.
The focused registry check resolved each Lean input and found exactly one source anchor per mutation.
The receipt port gate checked those mutations against the same source.
The full historical case-list check reports thirteen additional reclamation cases already present on `origin/main`.
