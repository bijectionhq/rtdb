#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/typed/work/work_step.rs"]
mod work_step;

use vstd::prelude::*;

verus! {
/// The wire prefix is always bounded. Decoding the count accepts the original
/// evidence exactly when encoding preserves every alternative in order.
fn rejection_window_preserves_admitted_evidence<T>(items: &[T], limit: usize) {
    let fits = work_step::alternatives_fit(items.len(), limit);
    let wire = work_step::reported(items, limit);
    let accepted = work_step::alternatives_fit(wire.len(), limit);
    assert(accepted);
    assert((wire@ == items@) == fits);
}
}

fn main() {}
