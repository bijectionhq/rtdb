#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database_identity;
#[path = "../../../rust/crates/value/src/database/order.rs"]
pub mod database_order;
pub mod database {
    pub use crate::database_identity::*;
    pub use crate::database_order as order;
}
#[path = "../../../rust/crates/storage-encoding/src/identity_order.rs"]
pub mod identity_order;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::database::{DatabaseId, Version}; }
#[path = "../../../rust/crates/storage-encoding/src/id/table.rs"]
mod table;
pub mod id { pub use crate::table::TableRef; }
#[path = "../../../rust/crates/storage-encoding/src/key_id/stored.rs"]
pub mod key_id;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
pub mod lawful_keys;
#[path = "../../../rust/crates/storage-encoding/src/algebra/fold.rs"]
pub mod algebra_fold;
pub mod algebra { pub use crate::algebra_fold as fold; }
#[path = "../../../rust/crates/storage-encoding/src/tally.rs"]
pub mod tally;

#[path = "../../../rust/crates/budget/src/fair_share.rs"]
mod fair_share;
#[path = "../../../rust/crates/budget/src/memory/fair/share_step.rs"]
mod share_step;
#[path = "../../../rust/crates/budget/src/memory/fair/shares.rs"]
mod shares;

mod laws;

fn main() {}
