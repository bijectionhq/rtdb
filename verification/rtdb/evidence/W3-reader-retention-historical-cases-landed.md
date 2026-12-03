# W3 reader-retention-historical-cases-landed

- SHA: `38cada3b6599aed0d354b179a7ab51721cba218f`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/r-w3-reader-retention-lean.H67vCOjB/check_reader_cases.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B verification/run.py --check-case-list` (.): exit 0

Result: PASS

The original baseline reports the four exact and conservative retention laws from `RTDB.Reclaim.ReaderRetention`.
The original five controls refuse omission of held cuts, omission of exact release order, comparison without a retirement certificate and the overlapping witness.
This run points the still-registered legacy cases at the landed replacement in a disposable directory.
