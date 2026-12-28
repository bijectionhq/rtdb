#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns the lookup.
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/comparison.rs"]
pub mod comparison;
#[path = "../../../rust/crates/scalar/src/lookup.rs"]
pub mod lookup;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/window_step.rs"]
pub mod window_step;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/ranked_key.rs"]
pub mod ranked_key;
pub mod operators { pub mod maintained { pub use crate::ranked_key; } }
#[path = "../../../rust/crates/typed-engine/src/judge/sweep_page.rs"]
mod sweep_page;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/window_key.rs"]
pub mod window_key;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/window_maps.rs"]
pub mod window_maps;

/// The proof looks at no reason.
pub mod ranked_plan {
    vstd::prelude::verus! {

    #[derive(Clone, Copy)]
    pub struct RefillReason;

    }
}

#[path = "../../../rust/crates/typed-engine/src/operators/maintained/window.rs"]
mod production;

mod laws;

fn main() {}
