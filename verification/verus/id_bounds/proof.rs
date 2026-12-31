#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_read;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/storage-encoding/src/index_key/bound.rs"]
pub mod bound;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;
#[path = "../../../rust/crates/scalar/src/decimal_order.rs"]
pub mod decimal_order;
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
#[path = "../../../rust/crates/storage-encoding/src/index_key/component.rs"]
pub mod component;
pub mod index_key {
    pub use crate::component::{component_is_its_form, component_of, component_read_back, split_ordered_component};
    pub use crate::ordered::{ordered_bytes, ordered_spec};
    pub use crate::bound::*;
    pub use crate::field::{Key, Scalar, key, key_before};
    pub use crate::value::{FieldValue, key_with};
    pub use crate::order::compare_scalars;
}
#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::algebra_heap as heap; }

#[path = "../../../rust/crates/query/src/sections/ordered_merge/selection.rs"]
pub mod selection;
#[path = "../../../rust/crates/storage-encoding/src/ordered_merge/page.rs"]
pub mod page;
#[path = "../../../rust/crates/storage-encoding/src/ordered_merge/position.rs"]
pub mod position;
#[path = "../../../rust/crates/storage-encoding/src/ordered_merge/keyset.rs"]
pub mod keyset;
pub mod ordered_merge { pub use crate::{keyset, page, position}; }

#[path = "../../../rust/crates/read/src/filter/term.rs"]
pub mod term;

#[path = "../../../rust/crates/read/src/filter/byte_match.rs"]
pub mod byte_match;
#[path = "../filter_meaning/leaf.rs"]
pub mod leaf;

#[path = "../../../rust/crates/read/src/filter/tuple_expr/alike.rs"]
pub mod alike;
use alike::alike;
#[path = "../typed_value_order/outside.rs"]
pub mod unkeyed_order;

#[path = "../../../rust/crates/read/src/filter/tuple_expr/value_order.rs"]
pub mod value_order;

/// The declarations that `meaning.rs` reads. Its matches name every filter, so they compile against this declaration and
/// the crate's. Only what it hands to `leaf` and `cells` has another carrier here.
pub mod filter {
    pub use crate::term;
    pub use crate::{leaf, meaning, needs};
    use vstd::prelude::*;
    use crate::model::Value;

    verus! {
    #[derive(Clone, Copy)]
    pub enum Compare { Eq, Ne, Lt, Le, Gt, Ge }
    pub enum Column { Id, Units, ValidFrom, ValidTo, Expires, Field(u64) }
    pub struct OrderKey { pub column: Column, pub descending: bool }
    pub struct Keyset(pub Vec<Value>);
    pub enum KeysetSide { After, Through }
    pub struct KeyInputs(pub u64);
    pub enum Filter {
        Compare { column: Column, op: Compare, value: Value },
        In { column: Column, values: Vec<Value> },
        Prefix { column: Column, prefix: Value },
        IsNull(Column),
        Contains { column: Column, value: Value },
        Keyset { order: Vec<OrderKey>, key: Keyset, side: KeysetSide },
        And(Vec<Filter>),
        Or(Vec<Filter>),
        Not(Box<Filter>),
        KeyIn { union: KeyInputs, residual: Option<Box<Filter>> },
        Spatial { column: u64, area: u64 },
    }
    }
}

#[path = "../typed_value_order/model.rs"]
pub mod model;

#[path = "../../../rust/crates/schema/src/model/index_value.rs"]
pub mod index_value;

#[path = "../../../rust/crates/read/src/filter/meaning.rs"]
pub mod meaning;

#[path = "../../../rust/crates/read/src/filter/needs.rs"]
pub mod needs;

#[path = "../../../rust/crates/storage-encoding/src/key_span.rs"]
pub mod key_span;
#[path = "../../../rust/crates/query/src/sections/key_walk.rs"]
pub mod key_walk;
mod sections {
    pub(crate) use crate::key_walk;
}
#[path = "../../../rust/crates/storage-encoding/src/row_key/key.rs"]
pub mod row_key;

#[path = "../../../rust/crates/read/src/filter/point_ids.rs"]
pub mod point_ids;
pub mod read { pub use crate::point_ids; }

#[path = "../../../rust/crates/query/src/sections/query_witness/early_page.rs"]
pub mod early_page;

#[path = "../../../rust/crates/storage-encoding/src/signed_word.rs"]
mod signed_word;

fn main() {}
