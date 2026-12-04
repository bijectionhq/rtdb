//! Messages and release negotiation for the ordered Store API.

mod release;
pub use release::{LINKED_STORE_RELEASE, STORE_RELEASE_HEADER, StoreRelease};

pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/rtdb.store.v1.rs"));
}
