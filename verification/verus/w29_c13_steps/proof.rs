#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/lifecycle/desk/operations/operations_w29_step.rs"]
mod operations_w29_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/swap/swap_w29_step.rs"]
mod swap_w29_step;
#[path = "../../../rust/crates/catalog/src/publish/publish_w29_step.rs"]
mod publish_w29_step;

/// The one type that `scoped_head_w29_step` reads of its sibling, as `rust/crates/log/src/scoped_head/annex_step.rs` states it.
mod annex_step {
    #[derive(Clone, Copy)]
    pub(crate) enum ControlBasis {
        Unfenced,
        Moving(u128),
        Resuming,
    }
}

mod laws;

fn main() {}
