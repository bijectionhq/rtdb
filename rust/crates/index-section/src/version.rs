use rtdb_storage_encoding::time::RowVersion;
use rtdb_scalar::big_endian;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use crate::section_layout as layout;
use serde::{Deserialize, Serialize};

/// One row version: the entity it belongs to and the event that wrote it, its system time, transaction version and within-commit ordinal.
/// An erase names the versions it erases this way, so every entry and retraction carrying one is hidden by it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct VersionId {
    pub iid: [u8; 16],
    pub system_from: i64,
    pub version: u64,
    pub ordinal: u64,
}

impl From<RowVersion> for VersionId {
    fn from(row: RowVersion) -> Self {
        Self::from_row(row)
    }
}

#[cfg(all(verus_keep_ghost, feature = "verus"))]
verus! {
pub open spec fn encoded(id: VersionId) -> Seq<u8> {
    layout::version_record(id.iid@, big_endian::bytes(id.system_from as u64),
        big_endian::bytes(id.version), big_endian::bytes(id.ordinal))
}
}

#[allow(clippy::indexing_slicing, reason = "The offset leaves eight bytes in the fixed record.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
    requires at <= 32,
    ensures
        layout::word_tail(bytes@, at as int) is Some,
        out == big_endian::value(layout::word_tail(bytes@, at as int)->0),
))]
fn word(bytes: &[u8; 40], at: usize) -> u64 {
    (bytes[at] as u64) << 56 | (bytes[at + 1] as u64) << 48
        | (bytes[at + 2] as u64) << 40 | (bytes[at + 3] as u64) << 32
        | (bytes[at + 4] as u64) << 24 | (bytes[at + 5] as u64) << 16
        | (bytes[at + 6] as u64) << 8 | bytes[at + 7] as u64
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl VersionId {
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out.iid == row.iid.0,
        out.system_from == row.system_from.0,
        row.position is None ==> out.version == 0
            && out.ordinal == layout::event_ordinal(row.commit_position as int, None),
        row.position matches Some(at) ==> out.ordinal == layout::event_ordinal(row.commit_position as int, Some(at.ordinal as int))
            && out.version == layout::transaction_number(at.transaction.0 as int),
    ))]
    fn from_row(row: RowVersion) -> Self {
        Self { iid: row.iid.0, system_from: row.system_from.0, version: row.transaction_version().0, ordinal: row.ordinal() }
    }

    /// Revision of the identity in persisted source maps.
    pub const ENCODING_REVISION: u32 = 2;

    /// The fixed-width encoding a section stores: the iid, then the system time, version and ordinal in big-endian order.
    pub const ENCODED: usize = 40;

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(
        ensures final(out)@ == layout::append_version(old(out)@, encoded(*self)),
    ))]
    pub fn encode(&self, out: &mut Vec<u8>) {
        rtdb_storage_encoding::field::put(out, &self.to_bytes());
    }

    #[allow(clippy::indexing_slicing, reason = "Fixed array indices are in bounds.")]
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures out@ == encoded(self)))]
    pub fn to_bytes(self) -> [u8; Self::ENCODED] {
        let i = self.iid;
        let t = big_endian::encode(self.system_from as u64);
        let v = big_endian::encode(self.version);
        let o = big_endian::encode(self.ordinal);
        let bytes = [
            i[0], i[1], i[2], i[3], i[4], i[5], i[6], i[7],
            i[8], i[9], i[10], i[11], i[12], i[13], i[14], i[15],
            t[0], t[1], t[2], t[3], t[4], t[5], t[6], t[7],
            v[0], v[1], v[2], v[3], v[4], v[5], v[6], v[7],
            o[0], o[1], o[2], o[3], o[4], o[5], o[6], o[7],
        ];
        #[cfg(all(verus_keep_ghost, feature = "verus"))]
        proof! { assert(bytes@ =~= encoded(self)); }
        bytes
    }

    #[allow(clippy::indexing_slicing, reason = "The iid occupies the first sixteen of forty bytes.")]
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out.iid@ == bytes@.take(16),
        out.system_from == big_endian::value(bytes@.skip(layout::field_offset(0))) as i64,
        out.version == big_endian::value(bytes@.skip(layout::field_offset(1))),
        out.ordinal == big_endian::value(bytes@.skip(layout::field_offset(2))),
    ))]
    pub fn decode(bytes: &[u8; Self::ENCODED]) -> Self {
        let mut iid = [0; 16];
        iid.copy_from_slice(&bytes[..16]);
        #[cfg(all(verus_keep_ghost, feature = "verus"))]
        proof! { assert(iid@ =~= bytes@.take(16)); }
        Self { iid, system_from: word(bytes, 16) as i64, version: word(bytes, 24), ordinal: word(bytes, 32) }
    }
}
