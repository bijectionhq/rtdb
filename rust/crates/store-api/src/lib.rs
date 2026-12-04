//! Messages and release negotiation for the ordered Store API.

mod release;
pub use release::{LINKED_STORE_RELEASE, STORE_RELEASE_HEADER, StoreRelease};

pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/rtdb.store.v1.rs"));
}

/// The attested contract Bijection speaks.
pub const STORE_API: &str = "rtdb.store.v1";

/// Whether the Store admits grants restricted to their scoped key prefixes.
pub const STORE_SCOPED_GRANTS_FEATURE: &str = "store.scoped-grants";
