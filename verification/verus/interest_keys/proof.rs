#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_typed_model;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;
#[path = "../../../rust/crates/scalar/src/decimal_order.rs"]
pub mod decimal_order;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/scalar/src/text_lookup.rs"]
pub mod text_lookup;
#[path = "../../../rust/crates/storage-encoding/src/id/placed.rs"]
pub mod placed;
#[path = "../../../rust/crates/storage-encoding/src/id/iid.rs"]
pub mod iid;
pub mod id { pub use crate::iid::Iid; }
#[path = "../../../rust/crates/storage-encoding/src/iid_order.rs"]
pub mod iid_order;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/storage-encoding/src/index_key/ordered.rs"]
pub mod ordered;
#[path = "../../../rust/crates/storage-encoding/src/index_key/field.rs"]
pub mod field;
#[path = "../../../rust/crates/storage-encoding/src/index_key/order.rs"]
pub mod order;
#[path = "../../../rust/crates/storage-encoding/src/index_key/value.rs"]
pub mod value;
#[path = "../../../rust/crates/storage-encoding/src/index_key/bound.rs"]
pub mod bound;
pub mod index_key {
    pub use crate::bound::*;
    pub use crate::field::{self, Scalar};
    pub use crate::value::{self, FieldValue};
    pub use crate::order::compare_scalars;
}

/// The declarations of `rtdb_typed_model::model` that these files read. Their matches name every variant, so they compile against
/// this declaration and the crate's. A float is its bits here, and `order_key` is the function that the crate calls.
pub mod model {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub struct F64(pub u64);

    /// The float that these bits are.
    pub uninterp spec fn float_of(bits: u64) -> f64;

    impl F64 {
        pub open spec fn word(self) -> u64 { crate::float_bits::key_of(self.0) }

        pub open spec fn held(self) -> f64 { float_of(self.0) }

        /// The crate returns the field itself. This body never answers, so the contract assumes nothing.
        #[verifier::exec_allows_no_decreases_clause]
        pub fn get(self) -> (out: f64)
            ensures out == self.held(),
        {
            loop {}
        }

        pub fn order_key(self) -> (out: u64)
            ensures out == self.word(),
        {
            crate::float_bits::key(self.0)
        }
    }

    /// The numbers of a vector, of which no contract speaks. This body never answers.
    #[verifier::exec_allows_no_decreases_clause]
    pub fn plain_components(components: &[u32]) -> std::borrow::Cow<'_, [f32]> { loop {} }

    /// The number that a struct holds stands for fields that no proof reads.
    pub enum Value {
        Null,
        Bool(bool),
        Int64(i64),
        Float64(F64),
        Utf8(String),
        Binary(Vec<u8>),
        Timestamp(i64),
        Id(Vec<u8>),
        Vector(Vec<u32>),
        Point { lon: F64, lat: F64 },
        List(Vec<Value>),
        Struct(u64),
        Decimal { scale: u8, unscaled: i128 },
        Geometry(Vec<u8>),
    }

    /// The fields that the index reads.
    pub struct PrimaryKey { pub prefix: Vec<u8>, pub suffix: Vec<u8> }

    pub struct Row {
        pub key: PrimaryKey,
        pub valid: ValidTime,
        pub expires: Option<i64>,
        pub columns: std::collections::BTreeMap<String, Value>,
    }

    pub struct ValidTime { pub from: i64, pub to: Option<i64> }
    }

    pub use crate::index_value;
}

#[path = "../../../rust/crates/typed-model/src/model/index_value.rs"]
pub mod index_value;

pub mod filter {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub enum Compare { Eq, Ne, Lt, Le, Gt, Ge }

    pub enum Column { Id, Units, ValidFrom, ValidTo, Expires, Field(String) }

    pub struct OrderKey { pub column: Column, pub descending: bool }
    }
}
#[path = "../../../rust/crates/typed-model/src/seek/term.rs"]
pub mod term;
pub mod seek { pub use crate::term; }

#[path = "../../../rust/crates/typed-model/src/query/tuple_expr/alike.rs"]
pub mod alike;
use alike::alike;
pub mod leaf { pub use crate::alike::settled; }
#[path = "../../../rust/crates/typed-model/src/query/tuple_expr/value_order.rs"]
pub mod value_order;

#[path = "../typed_value_order/outside.rs"]
pub mod unkeyed_order;

/// `decimal_order/laws.rs` names the file that it is about so.
pub mod production { pub use crate::decimal_order::*; }
#[path = "../decimal_order/laws.rs"]
pub mod decimal_laws;

#[path = "../typed_value_order/laws.rs"]
pub mod value_laws;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::{algebra_cut as cut, algebra_heap as heap}; }
#[path = "../../../rust/crates/storage-encoding/src/rows.rs"]
pub mod rows;

#[path = "../../../rust/crates/typed-engine/src/ordered_merge/selection.rs"]
pub mod selection;
#[path = "../../../rust/crates/typed-model/src/ordered_merge/page.rs"]
pub mod page;
#[path = "../../../rust/crates/typed-model/src/ordered_merge/position.rs"]
pub mod position;
#[path = "../../../rust/crates/typed-model/src/ordered_merge/keyset.rs"]
pub mod keyset;
pub mod ordered_merge { pub use crate::{keyset, page, position}; }
pub mod query {
    pub mod tuple_expr { pub use crate::value_order::{self, compare_values}; }
    pub mod equijoin { pub use crate::join_key::{self, JoinKey}; }
}

#[path = "../../../rust/crates/typed-model/src/query/equijoin/join_key.rs"]
pub mod join_key;
#[path = "../../../rust/crates/scalar/src/comparison.rs"]
pub mod comparison;
#[path = "../../../rust/crates/scalar/src/lookup.rs"]
pub mod lookup;
#[path = "../../../rust/crates/typed-model/src/maintained/counts.rs"]
pub mod counts;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/bags.rs"]
pub mod bags;
#[path = "../../../rust/crates/typed-model/src/maintained/shown.rs"]
pub mod shown;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/keyed_bags.rs"]
pub mod keyed_bags;

#[path = "../../../rust/crates/typed-model/src/planning/join_runs.rs"]
pub mod join_runs;
#[path = "../join_runs/laws.rs"]
pub mod run_laws;

#[path = "../join_key/laws.rs"]
pub mod key_laws;

#[path = "../../../rust/crates/adapter-services/src/protocol/interests/interval_step.rs"]
mod interval_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests/interval_tree.rs"]
mod interval_tree;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests/posting_step.rs"]
mod posting_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests/held_keys.rs"]
mod held_keys;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests/place_step.rs"]
mod place_step;

mod laws;

pub(crate) mod maintained {
    pub(crate) use crate::counts;
    pub(crate) use crate::counts::Refusal;
}

#[path = "../../../rust/crates/storage-encoding/src/signed_word.rs"]
mod signed_word;

fn main() {}
