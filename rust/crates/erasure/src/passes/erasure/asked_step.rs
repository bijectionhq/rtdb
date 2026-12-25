//! Whether an erase was asked about every file of its own database, which lets a file leave for the cold archive and a cold
//! manifest settle.
//!
//! A pass walks the newest root there is. The pass that runs right after an erase walks a root from before it, and a file
//! that a merge had logged by then is in no root yet. The writer records the first root that names such a file as owed before
//! it publishes that root ([`crate::progress::EraseProgress::RootOwed`]). So a coverage and a passed audit tell of every file
//! of a published root only where no owed root is left that no audit judged.
//!
//! `verification/verus/cold_line` mounts this file. The caller reads the evidence after the root that names the files was
//! published.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::joins::all_judged;

/// When the erase was last found to have no row in reach, where it was asked about every file. `passed` is the time of its
/// newest audit that stands, `covered` says that a pass covered the database, `audit_owed` that a pass wrote or failed since
/// the last audit that passed, and `judged` tells of each owed root of the database whether an audit judged it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if covered && !audit_owed && (forall|i: int| 0 <= i < judged@.len() ==> #[trigger] judged@[i]) { passed }
        else { None::<i64> }),
))]
pub(crate) fn asked_at(passed: Option<i64>, covered: bool, audit_owed: bool, judged: &[bool]) -> Option<i64> {
    if !covered || audit_owed { return None; }
    if !all_judged(judged) { return None; }
    passed
}
