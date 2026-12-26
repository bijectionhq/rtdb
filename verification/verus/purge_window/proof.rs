#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/erasure/src/receipt/window.rs"]
mod production;

use production::Member;
use vstd::prelude::*;

verus! {

fn another_position_needs_a_later_covering_erase(erase: u64, source: u64, named: bool, covers: bool) {
    let used = production::attributed(erase, source, named, covers);
    assert(used && source != erase ==> erase < source && named && covers);
    assert(source == erase ==> used);
}

/// A settled window leaves no database out: each was rewritten or found clear by a completed pass, or is disposed.
fn a_settled_window_discharges_every_database(members: &[Member]) {
    if let Ok(ways) = production::discharge(members) {
        assert forall|i: int| 0 <= i < members@.len() implies production::dischargeable(#[trigger] members@[i]) by {
            assert(production::discharges(members@[i], ways@[i]));
        }
    }
}

/// A retired database with no settled disposal keeps its window open, whatever claims name it.
fn a_retired_database_waits_for_its_disposal(members: &[Member], Ghost(at): Ghost<int>)
    requires 0 <= at < members@.len(), members@[at].retired, !members@[at].disposed,
{
    let judged = production::discharge(members);
    assert(judged is Err) by {
        if let Ok(ways) = judged {
            assert(production::discharges(members@[at], ways@[at]));
        }
    }
}

}

fn main() {}
