//! Logical history versions and physical log positions.

use crate::{error::{Anomaly, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Ordinal of the sole owner on the aligned Home log.
pub const HOME_OWNER: u32 = 0;

/// A place on a database's version line (SHARD-v1 §1): logical. Every transaction and control record has one, a
/// transaction's id is its version, and bases, receipts and feed cursors are versions. A stream's map turns the log
/// position of a record of the stream into its version.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename = "Pos")]
pub struct Version(pub u64);

impl Version {
    /// Converts the offset of a record in a contiguous zero-based log to its history position.
    pub fn from_zero_based_offset(offset: i64) -> Option<Self> {
        u64::try_from(offset).ok().map(|offset| Self(offset + 1))
    }
}

/// A record's place in its Logkeeper segment, as RTDB's foundation records carry it: physical. It is the number
/// Logkeeper's own `Lsn` carries, typed here for the crates below the log. A stream's map turns it into a [`Version`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Lsn(pub u64);

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
}

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
}

/// The identity of a database on the history line.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DatabaseId(pub [u8; 16]);

impl DatabaseId {
    /// Admits the exact 16-byte database identity from a protocol message.
    pub fn from_slice(bytes: &[u8]) -> Option<Self> {
        bytes.try_into().ok().map(Self)
    }

    pub fn from_uuid(id: uuid::Uuid) -> Self { Self(id.into_bytes()) }

    pub fn uuid(self) -> uuid::Uuid { uuid::Uuid::from_bytes(self.0) }

    pub fn from_log_number(log_number: u128) -> Self { Self(log_number.to_be_bytes()) }

    pub fn log_number(self) -> u128 { u128::from_be_bytes(self.0) }

    /// The simple hex form: catalog names and `rank` keys.
    pub fn hex(self) -> String { self.uuid().simple().to_string() }
}

impl fmt::Display for DatabaseId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.uuid().simple().fmt(formatter)
    }
}

impl From<uuid::Uuid> for DatabaseId {
    fn from(id: uuid::Uuid) -> Self { Self(*id.as_bytes()) }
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
        use sha2::{Digest, Sha256};

        let mut digest = Sha256::new();
        digest.update(b"rtdb.db.catalog-database-id.v1");
        digest.update(database.0);
        Self(digest.finalize().into())
    }

    pub fn producer(allocation: uuid::Uuid) -> Self {
        let mut bytes = [0; 32];
        bytes[16..].copy_from_slice(allocation.as_bytes());
        Self(bytes)
    }
}

/// The log identity a submission binds.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct LogId([u8; 32]);

impl LogId {
    pub fn of(database: DatabaseId) -> Self {
        use sha2::{Digest, Sha256};

        let mut digest = Sha256::new();
        digest.update(b"rtdb.adapter.v1.log\0");
        digest.update(database.0);
        Self(digest.finalize().into())
    }

    pub const fn from_bytes(bytes: [u8; 32]) -> Self { Self(bytes) }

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

/// The producer of an intake coordinate.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Src {
    Source,
}

/// A submitted predecessor or result on one database log.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct LogCut {
    pub log: LogId,
    pub through: Version,
}

impl LogCut {
    /// Log identifiers are opaque. An equal version in another log is incomparable.
    pub fn order(self, other: Self) -> Option<std::cmp::Ordering> {
        (self.log == other.log).then(|| self.through.cmp(&other.through))
    }
}

/// The head version installed by a database writer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WriterEpoch(pub u64);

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
}

/// The basis token names a history version on a database.
///
/// Versions are ordered only on one database's line: a fork child or a replacement database starts its own, which may
/// be numerically lower than the source's at the same history. So a cut has no `PartialOrd` or `Ord`, and a comparison
/// of cuts from two databases does not compile; [`Cut::order`] answers `None` across databases (Bijection Phase 2E
/// wave-4 #1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename = "Basis")]
pub struct Cut {
    #[serde(rename = "database_id")]
    pub database: DatabaseId,
    #[serde(rename = "position")]
    pub version: Version,
}

impl Cut {
    pub const WIDTH: usize = 24;

    pub fn new(database_id: [u8; 16], version: u64) -> Self {
        Self {
            database: DatabaseId(database_id),
            version: Version(version),
        }
    }

    pub fn database_id(self) -> [u8; 16] {
        self.database.0
    }

    pub fn version(self) -> Version {
        self.version
    }

    /// The order of `self` and `other` on their database's version line, or `None` when they name different databases
    /// and no order exists between them.
    pub fn order(self, other: Self) -> Option<std::cmp::Ordering> {
        (self.database == other.database).then(|| self.version.cmp(&other.version))
    }

    /// [`Self::version`] as a bare number, the form every basis took before versions were typed.
    pub fn position(self) -> u64 {
        self.version.0
    }

    pub fn to_bytes(self) -> [u8; Self::WIDTH] {
        let mut bytes = [0; Self::WIDTH];
        bytes[..16].copy_from_slice(&self.database.0);
        bytes[16..].copy_from_slice(&self.version.0.to_be_bytes());
        bytes
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let (database_id, rest) = bytes.split_first_chunk::<16>().ok_or_else(invalid_basis)?;
        let version = rest.try_into().map_err(|_| invalid_basis())?;
        Ok(Self::new(*database_id, u64::from_be_bytes(version)))
    }
}

fn invalid_basis() -> Anomaly {
    Anomaly::from_code(crate::errors::BASIS_ENCODING, "Invalid basis encoding")
}

/// An applied transaction cut: the position a request reads or writes at, and its system time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimedCut {
    pub basis: Cut,
    pub system_time: Timestamp,
}

/// A position in a database's history and its optional cut time in microseconds.
/// At a restore marker the time is the restore cap, if present.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalCut {
    pub position: u64,
    pub time_micros: Option<i64>,
}

#[cfg(test)]
mod tests {
    use super::{Coord, Cut, DatabaseId, LogId, SpaceId, Timestamp, Version};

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
    assert_eq!(id.log_number(), number);
    assert_eq!(id.hex(), uuid.simple().to_string());
    assert_eq!(id.to_string(), uuid.simple().to_string());
}
