#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/history/fence_edits/turn.rs"]
mod turn;

#[path = "../../../rust/crates/fold-persisted/src/history/fence_edits_step.rs"]
mod fence_edits_step;

use vstd::prelude::*;

verus! {

/// Only stamps can carry a ledger flag.
/// Every accepted flag is the one the writer would emit for that kind.
fn canonical_ledger_field(ledger: bool, stamp: bool) {
    let valid = fence_edits_step::valid_flag(ledger, stamp);
    let written = fence_edits_step::ledger_field(if stamp { Some(ledger) } else { None });
    assert(valid <==> (written == Some(ledger)));
}

/// Recording the issuer can change the fold even if a seal dominates the raise.
/// An unsealed raise still needs an enrolled issuer.
fn raise_after_enrollment(prior: Option<bool>, recorded: bool, enrollment: Option<bool>, enrolled: bool, applied: bool) {
    let issuer = fence_edits_step::issuer_changed(recorded, enrollment);
    let sealed = fence_edits_step::sealed(prior);
    let decision = turn::turn(sealed, enrolled);
    assert(decision is Dominated <==> prior == Some(true));
    assert(decision is Unenrolled <==> (prior != Some(true) && !enrolled));
    assert(issuer == (recorded || enrollment == Some(true)));
    if let turn::Turn::Applies = decision {
        let changed = fence_edits_step::changed(issuer, applied);
        assert(changed == (recorded || enrollment == Some(true) || applied));
    }
}

}

fn main() {}
