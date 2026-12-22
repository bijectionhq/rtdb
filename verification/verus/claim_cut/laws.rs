// Which bases a claim may name (`rtdb_tx` `transact/state.rs` `exact`).
use crate::cut_step::{CutSource, cut_source, recorded_time};
use vstd::prelude::*;

verus! {

/// No basis past the last applied version, and none of another database, is given a time.
pub fn an_unapplied_basis_is_unknown(same_database: bool, version: u64, head: u64, applied: u64, below_root: bool)
    requires !same_database || version > applied,
{
    let source = cut_source(same_database, version, head, applied, below_root);
    assert(source is Unknown);
}

/// A fork that has written nothing yet never answers its parent's root with its own head.
pub fn an_unwritten_fork_opens_its_history(version: u64, head: u64, applied: u64) {
    let source = cut_source(true, version, head, applied, true);
    assert(!(source is Head));
}

/// Only position zero is given a time that no batch recorded.
pub fn a_missing_time_is_refused(position: u64)
    requires position > 0,
{
    let time = recorded_time(None, position);
    assert(time is None);
}

}
