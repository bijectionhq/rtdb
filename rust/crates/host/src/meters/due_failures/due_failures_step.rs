//! The name and the tags of the series that counts the failed attempts of dues.
//!
//! `monitoring/rtdb-alerts.yml` names this series, its `kind` and the phase `overdue`.
//! `verification/verus/w27_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == "rtdb_due_failures_total"@))]
pub(super) const fn series_name() -> &'static str {
    "rtdb_due_failures_total"
}

/// Each tag with its value. No tag names a database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@[0].0@ == "kind"@, out@[0].1@ == kind@,
    out@[1].0@ == "phase"@, out@[1].1@ == phase@,
))]
pub(super) fn tags(kind: &'static str, phase: &'static str) -> [(&'static str, &'static str); 2] {
    [("kind", kind), ("phase", phase)]
}
