//! Logical history versions and physical log positions.

use crate::domain_hash;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use std::fmt;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Ordinal of the sole owner on the aligned Home log.
pub const HOME_OWNER: u32 = 0;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod coord_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_line;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod line;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal;
pub use cut::{Cut, DatabaseId, TimedCut};
pub use line::{Lsn, Version, WriterEpoch};
pub use terminal::{SuspensionFence, TerminalCut};

impl WriterEpoch {
    /// The epoch of uploads that no seated writer makes, as at the birth of a fork. No head version is zero.
    pub const GENESIS: Self = Self(0);
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
}

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DatabaseId {
    /// Admits the exact 16-byte database identity from a protocol message.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> bytes@.len() == 16,
        out matches Some(id) ==> id.0@ == bytes@,
    ))]
    pub fn from_slice(bytes: &[u8]) -> Option<Self> {
        Some(Self(cut_line::database(bytes)?))
    }
}

impl DatabaseId {
    pub fn from_uuid(id: uuid::Uuid) -> Self { Self(id.into_bytes()) }

    pub fn uuid(self) -> uuid::Uuid { uuid::Uuid::from_bytes(self.0) }

    pub fn from_log_number(log_number: u128) -> Self { Self(log_number.to_be_bytes()) }

    /// The simple hex form: catalog names and `rank` keys.
    pub fn hex(self) -> String { self.uuid().simple().to_string() }
}

impl fmt::Display for DatabaseId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.uuid().simple().fmt(formatter)
    }
}

impl From<uuid::Uuid> for DatabaseId {
    fn from(id: uuid::Uuid) -> Self { Self::from_uuid(id) }
}

impl From<DatabaseId> for uuid::Uuid {
    fn from(id: DatabaseId) -> Self { Self::from_bytes(id.0) }
}

/// The namespace of a database or shard catalog, or of a producer's object allocations.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SpaceId(pub [u8; 32]);

impl SpaceId {
    pub fn catalog(database: DatabaseId) -> Self {
        Self(domain_hash::of(b"rtdb.db.catalog-database-id.v1", &database.0))
    }

    pub fn producer(allocation: uuid::Uuid) -> Self {
        Self(coord_step::producer_name(allocation.into_bytes()))
    }
}

/// The log identity a submission binds.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[cfg_attr(verus_keep_ghost, verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct LogId([u8; 32]);

impl LogId {
    pub fn of(database: DatabaseId) -> Self {
        Self(domain_hash::of(b"rtdb.adapter.v1.log\0", &database.0))
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    impl LogId {
        pub closed spec fn identity(self) -> Seq<u8> { self.0@ }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LogId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.identity() == bytes@))]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self { Self(bytes) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.identity()))]
    pub const fn bytes(self) -> [u8; 32] { self.0 }
}

/// The precedence of an intake event within its source.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Coord {
    pub t: Timestamp,
    pub ord: u64,
}

/// The earliest version and system time retained for a table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryFloor {
    pub position: u64,
    pub system_time: Timestamp,
}

/// What the fold knows of the legal deadline of the erase at a position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EraseBy {
    /// Its deadline has passed, so its generation is due for destruction now.
    Passed,
    Due(Timestamp),
    /// The fold recorded no erase there: one inherited through a fork, before the child's own history.
    Unknown,
}

/// A submitted predecessor or result on one database log.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[cfg_attr(verus_keep_ghost, verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct LogCut {
    pub log: LogId,
    pub through: Version,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LogCut {
    /// Log identifiers are opaque. An equal version in another log is incomparable.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == cut_line::order_spec(self.log.identity() == other.log.identity(), self.through.0, other.through.0),
    ))]
    pub fn order(self, other: Self) -> Option<std::cmp::Ordering> {
        cut_line::order(cut_line::same_log(self.log.0, other.log.0), self.through.0, other.through.0)
    }
}

/// The identity of a speculative head generation within one incarnation of the head.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SpeculativeGeneration {
    pub incarnation: [u8; 16],
    pub generation: u64,
}

/// The coordinates of a verified query continuation.
/// A continuation re-executes its statement at `basis` and skips `offset` rows, so it answers the same rows only under
/// the erasure state its first page was read under: `erasure` commits to that state (the admitted family closure and
/// the head's own folded erases), and a resume under any other refuses `rtdb/erased-since-basis`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PageToken {
    pub basis: Cut,
    pub clock: Timestamp,
    pub offset: u64,
    pub request: [u8; 32],
    pub erasure: [u8; 32],
    /// The digest of the `offset` rows that the earlier pages sent.
    pub sent: [u8; 32],
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Cut {
    pub const WIDTH: usize = 24;

    /// The order of `self` and `other` on their database's version line, or `None` when they name different databases
    /// and no order exists between them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == cut_line::order_spec(self.database == other.database, self.version.0, other.version.0),
    ))]
    pub fn order(self, other: Self) -> Option<std::cmp::Ordering> {
        cut_line::order(self.database.same(other.database), self.version.0, other.version.0)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == cut_line::basis_spec(self.database.0@, self.version.0),
    ))]
    pub fn to_bytes(self) -> [u8; Self::WIDTH] {
        cut_line::encode(self.database.0, self.version.0)
    }
}

impl Cut {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let (database, version) = cut_line::decode(bytes, invalid_basis)?;
        Ok(Self::new(database, version))
    }
}

fn invalid_basis() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::BASIS_ENCODING, "Invalid basis encoding")
}

#[cfg(test)]
mod tests {
    use super::{Coord, Cut, DatabaseId, LogId, Lsn, SpaceId, Timestamp, Version};

    #[test]
    fn an_imported_suspension_reports_its_version_and_optional_time() {
        for time_micros in [None, Some(-1), Some(0)] {
            let fence = super::SuspensionFence { at: Lsn(8), version: Version(108), time_micros };
            let cut = fence.told();
            assert_eq!(cut, super::TerminalCut { position: 108, time_micros });
            assert_eq!(serde_json::to_value(cut).unwrap(), serde_json::json!({"position": 108, "time_micros": time_micros}));
        }
    }

    #[test]
    fn a_step_past_either_end_of_a_line_is_none() {
        assert_eq!((Version(7).previous(), Version(7).next()), (Some(Version(6)), Some(Version(8))));
        assert_eq!((Version(0).previous(), Version(u64::MAX).next()), (None, None));
        assert_eq!((Lsn(7).previous(), Lsn(7).next()), (Some(Lsn(6)), Some(Lsn(8))));
        assert_eq!((Lsn(0).previous(), Lsn(u64::MAX).next()), (None, None));
    }

    #[test]
    fn control_records_change_the_frontier_and_keep_the_decision_time() {
        let cut = |version| super::TimedCut { basis: Cut::new([1; 16], version), system_time: Timestamp(i64::MIN) };
        assert_eq!(cut(0).frontier(Version(7)), Version(7));
        assert_eq!(cut(0).predecessor_time(), None);
        for (decision, applied, end) in [(1, 7, 7), (7, 7, 7), (8, 7, 8), (u64::MAX, 7, u64::MAX)] {
            let at = cut(decision);
            assert_eq!(at.frontier(Version(applied)), Version(end));
            assert_eq!(at.predecessor_time(), Some(Timestamp(i64::MIN)));
        }
    }

    #[test]
    fn cuts_are_ordered_only_on_one_databases_line() {
        let source = Cut::new([1; 16], 35);
        let replacement = Cut::new([2; 16], 23);
        assert_eq!(source.order(replacement), None, "a replacement's lower version is not before the source's");
        assert_eq!(Cut::new([1; 16], 36).order(source), Some(std::cmp::Ordering::Greater));
        assert_eq!(Cut::new([1; 16], 35).order(source), Some(std::cmp::Ordering::Equal));
    }

    #[test]
    fn database_id_accepts_only_the_existing_16_byte_wire_identity() {
        let wire = *b"0123456789abcdef";
        assert_eq!(DatabaseId::from_slice(&wire).unwrap().0, wire);
        for wrong_width in [&[][..], &wire[..15], &[0; 17]] {
            assert_eq!(DatabaseId::from_slice(wrong_width), None);
        }
    }

    #[test]
    fn catalog_and_producer_spaces_preserve_their_name_bytes() {
        let database = DatabaseId(std::array::from_fn(|index| index as u8));
        assert_eq!(SpaceId::catalog(database).0, [
            0xc6, 0xc0, 0xb7, 0x12, 0x33, 0x12, 0x53, 0x6c,
            0x56, 0x2d, 0x38, 0xab, 0x19, 0xa4, 0x8f, 0x20,
            0x3e, 0xd0, 0x87, 0x15, 0xd5, 0x46, 0xfb, 0xf2,
            0x82, 0xdf, 0x78, 0x66, 0x30, 0xb5, 0xe4, 0x9e,
        ]);
        assert_eq!(SpaceId::producer(database.uuid()).0, [
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
        ]);
    }

    #[test]
    fn log_id_preserves_submission_binding_bytes() {
        let database = DatabaseId(std::array::from_fn(|index| index as u8));
        let binding = [
            0x18, 0x52, 0x13, 0x72, 0x9c, 0x8c, 0xde, 0xdc,
            0xfc, 0xd9, 0x1a, 0xd5, 0x59, 0x43, 0xb2, 0x5d,
            0x6a, 0x37, 0xcf, 0x82, 0xc7, 0x2f, 0x16, 0xbf,
            0x78, 0x1b, 0x4e, 0x90, 0x0d, 0x8b, 0xb0, 0x27,
        ];
        assert_eq!(LogId::of(database).bytes(), binding);
        assert_eq!(LogId::from_bytes(binding), LogId::of(database));
    }

    #[test]
    fn coordinates_order_signed_time_before_ordinal() {
        let earlier = Coord {
            t: Timestamp(-1),
            ord: u64::MAX,
        };
        let first = Coord {
            t: Timestamp(0),
            ord: 0,
        };
        let second = Coord {
            t: Timestamp(0),
            ord: 1,
        };
        assert!(earlier < first && first < second);
    }

    #[test]
    fn log_identity_precedes_any_version_comparison() {
        let cut = |id, version| super::LogCut { log: LogId::from_bytes([id; 32]), through: Version(version) };
        assert_eq!(cut(1, 35).order(cut(1, 35)), Some(std::cmp::Ordering::Equal));
        for position in [23, 35, 40] {
            assert_eq!(cut(1, 35).order(cut(2, position)), None);
        }
    }

    #[test]
    fn cut_keeps_the_basis_token_encoding() {
        let database_id = [42; 16];
        let position = 0x0102_0304_0506_0708;
        let token = Cut::new(database_id, position);
        let expected = database_id.into_iter().chain(1..=8).collect::<Vec<_>>();
        assert_eq!(token.to_bytes().as_slice(), expected);
        assert_eq!(Cut::from_bytes(&expected).unwrap(), token);
        assert_eq!(token.version(), Version(position));
        assert_eq!(token.position(), position);
        assert!(Cut::from_bytes(&expected[..23]).is_err());
        assert!(Cut::from_bytes(&[0; 25]).is_err());
        assert_eq!(
            serde_json::to_value(token).unwrap(),
            serde_json::json!({"database_id": database_id, "position": position}),
        );
    }
}

#[cfg(test)]
#[test]
fn applied_cut_keeps_the_database_position_and_time() {
    let cut = TimedCut { basis: Cut::new([3; 16], 4), system_time: Timestamp(7) };
    let encoded = serde_json::to_value(cut).unwrap();
    assert_eq!(encoded["basis"], serde_json::to_value(cut.basis).unwrap());
    assert_eq!(encoded["system_time"], serde_json::to_value(Timestamp(7)).unwrap());
    assert_eq!(serde_json::from_value::<TimedCut>(encoded).unwrap(), cut);
}

#[cfg(test)]
#[test]
fn database_id_round_trips_uuid_log_number_and_simple_hex() {
    let number = 0x0123_4567_89ab_cdef_fedc_ba98_7654_3210u128;
    let uuid = uuid::Uuid::from_u128(number);
    let id = DatabaseId::from_uuid(uuid);
    assert_eq!(id, DatabaseId::from(uuid));
    assert_eq!(id, DatabaseId::from_log_number(number));
    assert_eq!(id.uuid(), uuid);
    assert_eq!(id.hex(), uuid.simple().to_string());
    assert_eq!(id.to_string(), uuid.simple().to_string());
}
