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
pub mod index_key {
    pub use crate::field::{self, Scalar};
    pub use crate::value::{self, FieldValue};
    pub use crate::order::compare_scalars;
}

#[path = "../value_bytes/model.rs"]
pub mod value_model;
pub mod model {
    pub use crate::value_model::*;
    pub use crate::index_value;
}

#[path = "../../../rust/crates/typed-model/src/model/index_value.rs"]
pub mod index_value;

pub mod filter {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub enum Compare { Eq, Ne, Lt, Le, Gt, Ge }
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

#[path = "../../../rust/crates/typed-model/src/query/tuple_expr/unkeyed_order.rs"]
pub mod unkeyed_order;

/// `decimal_order/laws.rs` names the file that it is about so.
pub mod production { pub use crate::decimal_order::*; }
#[path = "../decimal_order/laws.rs"]
pub mod decimal_laws;

#[path = "../typed_value_order/laws.rs"]
pub mod value_laws;

#[path = "../../../rust/crates/scalar/src/signed_bytes.rs"]
pub mod signed_bytes;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/typed-model/src/count_contributors/frame.rs"]
mod frame;
#[path = "../../../rust/crates/typed-model/src/count_contributors/value_bytes.rs"]
mod value_bytes;
mod count_contributors { pub(crate) use crate::value_bytes::{self, shown_value}; }
#[path = "../value_bytes/laws.rs"]
mod bytes_laws;

#[path = "../../../rust/crates/typed-model/src/maintained/shown.rs"]
pub mod shown;
pub mod maintained {
    pub use crate::shown;
    pub(crate) use crate::counts;
    pub(crate) use crate::counts::Refusal;
}
#[path = "../../../rust/crates/typed-model/src/query/tuple_expr/number_form.rs"]
pub mod number_form;
use number_form::number_form;
#[path = "../../../rust/crates/typed-model/src/query/tuple_expr/group_key.rs"]
mod group_key;
#[path = "../group_key/laws.rs"]
mod group_laws;

#[path = "../../../rust/crates/scalar/src/extremum.rs"]
pub mod extremum;
#[path = "../../../rust/crates/typed-model/src/query/tuple_expr/written_order.rs"]
pub mod written_order;
#[path = "../written_order/laws.rs"]
mod written_laws;
#[path = "../../../rust/crates/typed-model/src/operators/query/tuple_expr/written_value.rs"]
mod written_value;

#[path = "../../../rust/crates/scalar/src/comparison.rs"]
pub mod comparison;
#[path = "../../../rust/crates/scalar/src/lookup.rs"]
pub mod lookup;
#[path = "../../../rust/crates/typed-model/src/maintained/counts.rs"]
pub mod counts;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/bags.rs"]
pub mod bags;

mod laws;

pub(crate) mod query {
    pub(crate) mod tuple_expr {
        pub(crate) use crate::group_key;
        pub(crate) use crate::group_key::distinct_bytes;
        pub(crate) use crate::value_order;
        pub(crate) use crate::written_order;
        pub(crate) use crate::written_order::NoOrder;
        pub(crate) use crate::written_order::compare_written;
        pub(crate) use crate::written_order::in_order;
    }
}

#[path = "../../../rust/crates/storage-encoding/src/signed_word.rs"]
mod signed_word;

fn main() {}
