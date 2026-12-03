# W3 collector-reader-source-retirement-landed

- SHA: `e36b9d88f72a037c80c84d5f9bafd9c820707aa2`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 35.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/run.py --check-case-list` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code c04a5e1ec5 HEAD -- verification/tla/RTDBReclaim.tla verification/tla/RTDBReclaim-turnover.cfg verification/tla/RTDBReclaim-reader.cfg verification/tla/RTDBReclaim-authority.cfg` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git cat-file -e 5f39e0ac9367b6a344d908ff7a8078d8be4e9f70:verification/tla/ReclamationAuthority.tla` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git cat-file -e 4bed8fe25f86d32e5ec5c1c3ae1283f269a4c3b8:verification/tla/CollectorTurnover.cfg` (.): exit 0

Result: PASS
