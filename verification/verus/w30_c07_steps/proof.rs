#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/changes/src/changes/page_admit_step.rs"]
mod page_admit_step;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/adapter_read/adapter_read_w30_step.rs"]
mod adapter_read_w30_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/decisions/decisions_w30_step.rs"]
mod decisions_w30_step;

use vstd::prelude::*;

verus! {

/// The two evidence checks in DecisionInput::wave_evidence must agree on the prepared reads.
fn wave_evidence_matches_the_basis(generation: bool, cut: bool, mark: bool, eligible: bool) -> (accepted: bool)
    ensures accepted <==> generation && cut && mark && eligible,
{
    decisions_w30_step::shares_basis(generation, cut) && decisions_w30_step::joins_wave(mark, eligible)
}

}

fn main() {}
