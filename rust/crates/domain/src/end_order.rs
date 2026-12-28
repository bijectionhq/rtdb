//! The order that ended a dropped database, as its End and a signed statement of the End name it.
//!
use sha2::{Digest, Sha256};

use rtdb_storage_encoding::format_tag;

const RECORD: &[u8] = format_tag::named(b"rtdb/end-order-record/v1\0");

/// Names the order that made the End of a dropped database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct EndOrder([u8; 32]);

/// Whether somebody ordered a drop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DropOrdered {
    /// RTDB ended a database that no name served.
    ByNobody,
    By(EndOrder),
}

impl EndOrder {
    pub fn recorded(kept: &[u8]) -> Self {
        let mut digest = Sha256::new();
        digest.update(RECORD);
        digest.update(kept);
        Self(digest.finalize().into())
    }

    /// The digest that a head or a statement holds.
    pub fn named(digest: [u8; 32]) -> Self { Self(digest) }

    pub fn bytes(&self) -> &[u8; 32] { &self.0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recorded_orders_bind_the_whole_record() {
        let order = EndOrder::recorded(b"one");
        assert_ne!(order, EndOrder::recorded(b"two"));
        assert_eq!(EndOrder::named(*order.bytes()), order);
    }
}
