//! Whether an erase was asked about every file of its own database, which lets a file leave for the cold archive and a cold
//! manifest settle.
//!
//! A pass walks the newest root there is. The pass that runs right after an erase walks a root from before it, and a file
//! that a merge had logged by then is in no root yet. The writer records the first root that names such a file as owed before
//! it publishes that root ([`crate::progress::EraseProgress::RootOwed`]). So a coverage and a passed audit tell of every file
//! of a published root only where no owed root is left that no audit judged. The answer is dated by the last of those audits.
//!
//! `verification/verus/cold_line` mounts this file. The caller reads the evidence after the root that names the files was
//! published.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// By when the erase was found to have no row in reach, where it was asked about every file. `passed` is the time of its
/// newest audit that stands, `covered` says that a pass covered the database, `audit_owed` that a pass wrote or failed since
/// the last audit that passed, and `judged` tells of each owed root of the database by when an audit had judged it. The caller
/// relies on the date being no earlier than any audit that the answer rests on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some == (covered && !audit_owed && passed is Some
            && forall|i: int| 0 <= i < judged@.len() ==> (#[trigger] judged@[i]) is Some),
        out matches Some(at) ==> {
            &&& passed->0 <= at
            &&& forall|i: int| 0 <= i < judged@.len() ==> (#[trigger] judged@[i])->0 <= at
            &&& out == passed || exists|i: int| 0 <= i < judged@.len() && #[trigger] judged@[i] == out
        },
))]
pub(crate) fn asked_at(passed: Option<i64>, covered: bool, audit_owed: bool, judged: &[Option<i64>]) -> Option<i64> {
    if !covered || audit_owed { return None; }
    let mut at = passed?;
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            covered, !audit_owed, passed is Some, passed->0 <= at,
            read <= judged@.len(),
            forall|i: int| 0 <= i < read ==> (#[trigger] judged@[i]) is Some && judged@[i]->0 <= at,
            Some(at) == passed || exists|i: int| 0 <= i < read && #[trigger] judged@[i] == Some(at),
        decreases judged@.len() - read,
    ))]
    while read < judged.len() {
        match judged[read] {
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(judged@[read as int] is None); }
                return None;
            }
            Some(seen) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(judged@[read as int] == Some(seen)); }
                if at < seen { at = seen; }
            }
        }
        read += 1;
    }
    Some(at)
}
