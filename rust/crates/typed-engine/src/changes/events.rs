//! Ordered feed positions and visibility of address-only change markers.

use {rtdb_storage_encoding::coord::Version, rtdb_storage_encoding::id::TableRef};

/// Where an event lies in the change order: its commit's version, then its opaque 32-byte event key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventPosition {
    pub at: Version,
    pub key: [u8; 32],
}

/// What a consumer is delivered for an address-only event: its position, its table and that it is erased. Never a cell, a key or a
/// label: the cell derives from the row's iid and would let a consumer link the erased events of one row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Marker {
    pub position: EventPosition,
    pub table: TableRef,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positions_order_by_version_then_by_receipt() {
        let first = EventPosition { at: Version(1), key: [0; 32] };
        let next = EventPosition { at: Version(1), key: [255; 32] };
        let later = EventPosition { at: Version(2), key: [0; 32] };
        assert!(first < next && next < later);
    }

}
