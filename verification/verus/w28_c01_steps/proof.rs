#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/truth.rs"]
mod truth;
#[path = "../../../rust/crates/value/src/extremum.rs"]
mod extremum;
#[path = "../../../rust/crates/value/src/order/zeros.rs"]
mod zeros;

#[path = "../../../rust/crates/value/src/format_tag.rs"]
mod format_tag;
#[path = "../../../rust/crates/value/src/unit_digest/held_form.rs"]
mod held_form;

#[path = "../../../rust/crates/fold-persisted/src/history/evidence_step.rs"]
mod evidence_step;

mod laws;

fn main() {}
