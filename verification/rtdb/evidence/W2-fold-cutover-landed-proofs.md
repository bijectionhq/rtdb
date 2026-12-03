# W2 fold-cutover-landed-proofs

- SHA: `d3a4500360da5248636644eacc98500688561f82`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py fold replica_admission certified_checkpoint readback_identity retained_change_history codec maintenance_class --evidence /tmp/r-w2-fold-cutover-landed-solver` (.): exit 1

Result: FAIL — command exited 1

The outer invocation held one machine semaphore slot and checked the disk floor after acquiring it.
The certified checkpoint, codec and fold baselines verified every required function, including the new digest and readiness laws.
The two certified checkpoint controls, one codec control and 25 preceding fold controls matched their declared diagnostics.
Substituting a source before the regression guards triggered three `applied_update` postcondition diagnostics instead of one.
`4e9f491737` isolates the substituted watermark to the successful return path.
