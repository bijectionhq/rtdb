#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/judge/judge_step.rs"]
mod production;

#[path = "../../../rust/crates/typed/src/judge/staging.rs"]
mod staging;

#[path = "../../../rust/crates/typed/src/filter/instants.rs"]
mod instants;

mod judge { pub(crate) use crate::production as judge_step; }
mod filter { pub(crate) use crate::instants; }
#[path = "../../../rust/crates/typed/src/judge/unchanged.rs"]
mod unchanged;

extern crate self as rtdb_value;
#[path = "../../../rust/crates/scalar/src/comparison.rs"]
pub mod comparison;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
pub mod coord;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/typed/src/submit/window.rs"]
mod window;
#[path = "../../../rust/crates/typed/src/submit/erasure.rs"]
mod erasure;
#[path = "../../../rust/crates/typed/src/submit/fit.rs"]
mod fit;
#[path = "../../../rust/crates/typed/src/bound/exposure.rs"]
mod exposure;
mod bound { pub(crate) use crate::exposure; }
#[path = "../../../rust/crates/typed/src/bound/pool.rs"]
mod pool;
#[path = "../../../rust/crates/typed/src/bound/timeline/span.rs"]
mod span;
#[path = "../../../rust/crates/typed/src/judge/bounds/prefix.rs"]
mod prefix;
#[path = "../../../rust/crates/typed/src/judge/unique.rs"]
mod unique;
#[path = "../../../rust/crates/typed/src/judge/evidence.rs"]
mod evidence;
#[path = "../../../rust/crates/typed/src/judge/guard_reads.rs"]
mod guard_reads;
#[path = "../../../rust/crates/typed/src/judge/unique_read.rs"]
mod unique_read;
#[path = "../../../rust/crates/typed/src/judge/bounds/debits.rs"]
mod debits;
#[path = "../../../rust/crates/typed/src/judge/bounds/rows.rs"]
mod rows;
#[path = "../../../rust/crates/typed/src/judge/bounds/charges.rs"]
mod charges;
#[path = "../../../rust/crates/typed/src/judge/bounds/shifts.rs"]
mod shifts;
#[path = "../../../rust/crates/typed/src/judge/bounds/verdict.rs"]
mod verdict;
/// The disposition `debits.rs` matches. Its exhaustive match compiles against this declaration and the crate's.
mod submit {
    pub(crate) use crate::fit;
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub enum BoundDisposition { Refuse, OweDebt }
    }
}
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
/// The typed value `scope.rs` matches. Its exhaustive match compiles against this declaration and the crate's.
mod model {
    use std::collections::BTreeMap;
    use vstd::prelude::*;

    verus! {
    pub struct F32(pub f32);
    pub struct F64(pub f64);
    pub enum Value {
        Null, Bool(bool), Int64(i64), Float64(F64), Utf8(String), Binary(Vec<u8>), Timestamp(i64), Id(Vec<u8>),
        Vector(Vec<F32>), Point { lon: F64, lat: F64 }, List(Vec<Value>), Struct(BTreeMap<String, Value>),
        Decimal { scale: u8, unscaled: i128 }, Geometry(Vec<u8>),
    }
    }
}
#[path = "../../../rust/crates/typed/src/bound/scope.rs"]
mod scope;

#[path = "../../../rust/crates/index/src/kept_total/coverage.rs"]
mod coverage;

mod laws;

#[path = "../../../rust/crates/value/src/algebra/cut.rs"]
pub mod algebra_cut;
#[path = "../../../rust/crates/value/src/algebra/fold.rs"]
pub mod algebra_fold;
pub mod algebra { pub use crate::algebra_cut as cut; pub use crate::algebra_fold as fold; }

fn main() {}
