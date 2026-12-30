//! A database identity followed by its incarnation marker in network byte order.

use rtdb_storage_encoding::coord::Cut;
use rtdb_value::database::{DatabaseId, Version};
#[cfg(verus_keep_ghost)]
use {rtdb_value::big_endian, vstd::prelude::*};

/// Identifies the database incarnation even when a name has moved to a different history line.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, Debug, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Eq, PartialEq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct DatabaseIncarnation {
    pub database: DatabaseId,
    pub marker: Version,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DatabaseIncarnation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.database.0@ == bytes@.take(16),
        out.marker.0 == big_endian::value(bytes@.skip(16)),
        bytes@ == out.database.0@ + big_endian::bytes(out.marker.0),
    ))]
    pub fn from_bytes(bytes: [u8; 24]) -> Self {
        let b = bytes;
        let database = [
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
            b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15],
        ];
        let marker = (b[16] as u64) << 56 | (b[17] as u64) << 48 | (b[18] as u64) << 40 | (b[19] as u64) << 32
            | (b[20] as u64) << 24 | (b[21] as u64) << 16 | (b[22] as u64) << 8 | b[23] as u64;
        #[cfg(verus_keep_ghost)]
        proof! {
            big_endian::bytes_value(bytes@.skip(16));
            assert(bytes@.skip(16).take(8) =~= bytes@.skip(16));
            assert(database@ =~= bytes@.take(16));
            assert(bytes@.take(16) + bytes@.skip(16) =~= bytes@);
        }
        Self { database: DatabaseId(database), marker: Version(marker) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == self.database.0@ + big_endian::bytes(self.marker.0),
    ))]
    pub fn bytes(self) -> [u8; 24] {
        Cut { database: self.database, version: self.marker }.to_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incarnation_preserves_database_and_all_eight_marker_bytes() {
        let bytes = *b"0123456789abcdef\x80\x01\x02\x03\x04\x05\x06\xff";
        let incarnation = DatabaseIncarnation::from_bytes(bytes);
        assert_eq!(incarnation.database, DatabaseId(*b"0123456789abcdef"));
        assert_eq!(incarnation.marker, Version(0x8001_0203_0405_06ff));
        assert_eq!(incarnation.bytes(), bytes);
    }
}
