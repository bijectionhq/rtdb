#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_read;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/storage-encoding/src/index_key/bound.rs"]
pub mod bound;

pub mod index_key {
    pub use crate::bound::*;
}

#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::algebra_heap as heap; }

#[path = "../../../rust/crates/query/src/sections/ordered_merge/selection.rs"]
mod selection;
#[path = "../../../rust/crates/query/src/sections/ordered_merge/page.rs"]
mod page;
#[path = "../../../rust/crates/query/src/sections/ordered_merge/observed.rs"]
mod observed;
#[path = "../../../rust/crates/query/src/sections/ordered_merge/step_parts.rs"]
mod step_parts;

mod sections {
    pub(crate) mod ordered_merge {
        pub(crate) use crate::page;
        pub(crate) use crate::selection;
        pub(crate) use crate::selection::ordered_position;
    }
}

fn main() {}
