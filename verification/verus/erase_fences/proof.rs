extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/erase-ledger/src/mark_step.rs"]
mod mark;

use rtdb_storage_encoding::algebra::join::mark_covers;
use vstd::prelude::*;

verus! {

/// `RTDB.Erase.Lifetime.Step.mark` over the production step: a raise to the erase's position covers it, and no later raise,
/// by any publisher and to any position, uncovers it.
fn an_acknowledged_erase_stays_marked(standing: Option<u64>, erase: u64, closed: bool, closed_later: bool, other: Option<u64>) {
    if let Some(marked) = mark::raised(standing, closed, Some(erase)) {
        assert(mark_covers(marked, Some(erase)));
        if let Some(later) = mark::raised(marked, closed_later, other) {
            assert(mark_covers(later, Some(erase)));
        }
    }
}

/// Closing a mark preserves retries of covered erases and refuses every later position.
fn a_closed_mark_accepts_exactly_covered_erases(standing: u64, erase: u64)
{
    let result = mark::raised(Some(standing), true, Some(erase));
    assert(result == if erase <= standing { Some(Some(standing)) } else { None });
}

}

#[path = "../../../rust/crates/storage-encoding/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_join as join; }

fn main() {}
