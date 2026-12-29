#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_plan;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/plan/src/join_push.rs"]
mod join_push;
pub use join_push::JoinKind;
#[path = "../../../rust/crates/query/src/join_step.rs"]
mod join_step;

#[path = "../../../rust/crates/cell-registers/src/passes/cadence.rs"]
mod cadence;
#[path = "../../../rust/crates/cell-registers/src/passes/due_step.rs"]
mod due_step;

#[path = "../../../rust/crates/storage-encoding/src/budget/limits.rs"]
pub mod budget;
#[path = "../../../rust/crates/budget/src/traffic_lane/lanes.rs"]
mod lanes;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
mod truth;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
mod float_bits;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/instant_text/instant.rs"]
mod instant;
mod instant_text { pub use crate::instant::Instant; }
#[path = "../../../rust/crates/scalar/src/native_order.rs"]
mod native_order;
#[path = "../../../rust/crates/scalar/src/key_order.rs"]
mod key_order;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
mod lex_native;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
mod byte_order_keys;
#[path = "../../../rust/crates/storage-encoding/src/tree.rs"]
mod tree;
#[path = "../../../rust/crates/scalar/src/decimal_order.rs"]
mod decimal_order;
#[path = "../../../rust/crates/scalar/src/float_as_decimal.rs"]
mod float_as_decimal;
#[path = "../../../rust/crates/storage-encoding/src/order/local_time.rs"]
mod local_time;
#[path = "../../../rust/crates/storage-encoding/src/order/key.rs"]
mod key;
#[path = "../../../rust/crates/storage-encoding/src/order/settled.rs"]
mod settled;
#[path = "../../../rust/crates/storage-encoding/src/order/coefficient.rs"]
mod coefficient;
#[path = "../../../rust/crates/storage-encoding/src/order/number.rs"]
mod number;

/// The part of `order/node.rs` that `number.rs` names: how a sort places two keys without members. The law that reads it,
/// `numbers_stand_in_one_order`, is not required of this area. Cargo Verus proves it against the shipped `node.rs`.
mod node {
    use crate::{key::OrderKey, settled::settled_order, tree::Rule, truth::Order};
    use vstd::prelude::*;

    verus! {

    pub ghost enum KeyHead<'a> { Key(OrderKey<'a>), Name(Seq<u8>), Pair }

    pub type Rest<'a> = spec_fn(OrderKey<'a>, OrderKey<'a>) -> Order;

    pub open spec fn place_rule<'a>(rest: Rest<'a>) -> Rule<KeyHead<'a>> {
        |left: KeyHead<'a>, right: KeyHead<'a>| match (left, right) {
            (KeyHead::Key(a), KeyHead::Key(b)) =>
                if settled_order(a, b) is Some { settled_order(a, b) } else { Some(rest(a, b)) },
            _ => None::<Order>,
        }
    }

    }
}

mod laws;

fn main() {}
