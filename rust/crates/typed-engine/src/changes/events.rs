//! Ordered feed positions and visibility of address-only change markers.

use {rtdb_storage_encoding::coord::Version, rtdb_value::id::TableRef, rtdb_domain::scope::ScopeFilter};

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

/// What admits a reader to an event, kept with its address: whether the row's table governed visibility by label when it was
/// written. It holds no label: a label can carry erasable data.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Access {
    pub governed: bool,
}

/// Whether `reader` is shown the marker `access` describes. A table without a visibility declaration admits every reader (the
/// caller's table read right is checked before the scan). A governed table admits only a reader whose visibility covers the whole
/// table, `Unrestricted`: a marker would otherwise reveal that a protected event existed where the filtered feed hides it, so a
/// public or label-scoped reader skips it as it skips an invisible event.
pub fn admits_reader(reader: &ScopeFilter, access: &Access) -> bool {
    rtdb_typed_model::changes::changes_step::marker_visible(access.governed, matches!(reader, ScopeFilter::Unrestricted))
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

    #[test]
    fn a_governed_marker_requires_unrestricted_visibility() {
        let governed = Access { governed: true };
        assert!(!admits_reader(&ScopeFilter::PublicOnly, &governed));
        assert!(admits_reader(&ScopeFilter::Unrestricted, &governed));
        assert!(admits_reader(&ScopeFilter::PublicOnly, &Access::default()));
    }
}
