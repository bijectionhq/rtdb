// Which bases a claim may name (`rtdb_tx` `transact/state.rs` `named_cut`).
use crate::cut_step::{CutSource, claim_source, recorded_time};
use vstd::prelude::*;

verus! {

/// A basis that a restore undid is given no time, whatever else holds of it, and the answer is the refusal of that restore.
pub fn an_undone_basis_is_refused(refusal: u64, version: u64, head: u64, applied: u64, below_root: bool) {
    let claim = claim_source(true, Some(refusal), version, head, applied, below_root);
    assert(claim == Err::<CutSource, u64>(refusal));
}

/// A basis that no restore undid, or that belongs to another database, never answers with one.
pub fn only_an_undone_basis_takes_the_refusal(
    same_database: bool, undone: Option<u64>, version: u64, head: u64, applied: u64, below_root: bool,
)
    requires undone is None || !same_database,
{
    let claim = claim_source(same_database, undone, version, head, applied, below_root);
    assert(claim is Ok);
}

/// No basis past the last applied version, and none of another database, is given a time.
pub fn an_unapplied_basis_is_unknown(same_database: bool, version: u64, head: u64, applied: u64, below_root: bool)
    requires !same_database || version > applied,
{
    let claim = claim_source(same_database, None::<u64>, version, head, applied, below_root);
    assert(claim == Ok::<CutSource, u64>(CutSource::Unknown));
}

/// A fork that has written nothing yet never answers its parent's root with its own head.
pub fn an_unwritten_fork_opens_its_history(version: u64, head: u64, applied: u64) {
    let claim = claim_source(true, None::<u64>, version, head, applied, true);
    assert(claim != Ok::<CutSource, u64>(CutSource::Head));
}

/// Only position zero is given a time that no batch recorded.
pub fn a_missing_time_is_refused(position: u64)
    requires position > 0,
{
    let time = recorded_time(None, position);
    assert(time is None);
}

}
