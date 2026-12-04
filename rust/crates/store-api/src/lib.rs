//! Messages and release negotiation for the ordered Store API.

mod release;
pub use release::{LINKED_STORE_RELEASE, STORE_RELEASE_HEADER, StoreRelease};

pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/rtdb.store.v1.rs"));
}

mod append;
mod validate;
mod writer;
pub use append::{StoreAppendInput, append_reply};
pub use validate::{database_id, ranges, reads_within, within};
pub use writer::{fence, ordered_claim};

pub mod action;
pub use action::StoreAction;
