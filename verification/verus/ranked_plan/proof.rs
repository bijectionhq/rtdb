#![feature(proc_macro_hygiene)]

use vstd::prelude::*;

#[path = "../../../rust/crates/typed/src/request_limit.rs"]
mod request_limit;

mod read {
    use super::*;

    verus! {
    /// Why a ranking that allowed approximation was answered exactly, as `read/work.rs` names it.
    #[derive(Clone, Copy)]
    pub enum ExactFallback { ReaderLabels, NoActiveRouter }
    }
}

#[path = "../../../rust/crates/typed/src/maintained/ranked_plan.rs"]
mod ranked_plan;

fn main() {}
