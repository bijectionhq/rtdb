#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_typed_model;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/typed-engine/src/operators/maintained/ranked_answer/layout_step.rs"]
mod layout_step;

#[path = "../../../rust/crates/text/src/score/counts.rs"]
mod counts;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
mod float_bits;

#[path = "../../../rust/crates/value/src/framing.rs"]
mod framing;

#[path = "../reply_inputs/hashing.rs"]
mod hashing;

mod leaf;

// The declarations of the parts that `layout.rs` reads, with the names and types of production. Only a leaf's carrier differs.
mod hash { pub type Digest = [u8; 32]; }
mod model {
    pub struct F64(pub u64);
    pub struct Row(());
    pub struct TableName { pub schema: crate::leaf::Text, pub name: crate::leaf::Text }
}
mod read {
    pub enum AdapterOrigin { Committed { database: Option<[u8; 16]>, position: u64 }, Staged }
}
mod operators {
    pub mod maintained {
        pub use crate::maintained::{fused_top_k, text_top_k, top_k};
    }
}
mod maintained {
    pub mod top_k {
        pub struct ExactVectorCounter { pub examined: u64, pub beyond: u64, pub within: Option<crate::model::F64> }
    }
    pub mod text_top_k {
        pub enum TextCorpusMode { Exact, PublishedEpoch }
        pub use crate::counts::TextStatistics;
    }
    pub mod fused_top_k {
        pub struct FusedTopEntry<R> {
            pub table: crate::model::TableName,
            pub place: Vec<u8>,
            pub id: Vec<u8>,
            pub score: crate::model::F64,
            pub ranks: Vec<Option<u32>>,
            pub row: R,
        }
    }
}

#[path = "../../../rust/crates/typed-engine/src/operators/maintained/ranked_answer/layout.rs"]
mod layout;

mod laws;

fn main() {}
