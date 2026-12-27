//! What a pool stores of one row deadline of a database: its keyed name, where it fires and when.

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[allow(clippy::indexing_slicing, reason = "The step contracts and loop invariants bound every index.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod name_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "timer/target_step.rs"]
mod target_step;
#[allow(clippy::indexing_slicing, reason = "The UUID version and variant are at fixed offsets in a 16-byte array.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod timer_w42_step;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use std::fmt;

use rtdb_value::id::TableRef;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use uuid::Uuid;

use target_step::TargetKind;

/// Where the pool routes a row deadline when it fires (SHARD-v2 R4, R11, R12): the database armed it under is always
/// the one the head names, home, and the target says which part of it owns the slot.
///
/// A database of one shard arms `Unsharded`, the absent encoding. A database of shards arms `Shard(giver)`.
/// Both are hints about the arming owner. A fire resolves the row's place at home's current placement, so a
/// split, merge or seat transfer can change where the due lands without changing the due.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, Eq, PartialEq, PartialOrd, Ord, Hash, Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum DueTarget {
    /// Home armed the slot while it owned every place.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), default)]
    Unsharded,
    /// The slot was armed by this shard of a database of shards; the owner of the row's place at fire time decides.
    Shard(u32),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DueTarget {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (*self is Unsharded)))]
    pub fn is_unsharded(&self) -> bool {
        let kind = match *self { Self::Unsharded => TargetKind::Unsharded, Self::Shard(s) => TargetKind::Shard(s) };
        target_step::target_is_unsharded(kind)
    }
}

/// The name of one deadline slot outside the index: a digest of its row, its role and its event, keyed by the database.
/// It tells nothing about the row to a reader without the key, and the index at the head resolves it
/// (`rtdb_row_deadline_store::RowDeadlineIndex::named_slot`). The event id alone would not do: it is an unkeyed digest of what armed it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(transparent))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TimerId(Uuid);

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl TimerId {
    /// The name that `keyed` is: the digest of a slot under the key of its database, which `rtdb_row_deadline_store::TimerNames` takes.
    pub fn of_keyed_name(keyed: [u8; 16]) -> Self { Self(Uuid::from_bytes(timer_w42_step::keyed_name(keyed))) }

    pub fn as_bytes(&self) -> &[u8; 16] { self.0.as_bytes() }

    /// Reads the form that [`fmt::Display`] writes and no other, so that one name has one spelling.
    pub fn parse(name: &str) -> Option<Self> {
        name_step::parse_name(name.as_bytes()).map(|bytes| Self(Uuid::from_bytes(bytes)))
    }

    /// The place before every name, for a walk in order. No deadline has it.
    pub fn first() -> Self { Self(Uuid::nil()) }

    /// A name that no database derived, for tests of what holds one.
    #[doc(hidden)]
    pub fn of_test(id: u128) -> Self { Self(Uuid::from_u128(id)) }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl fmt::Display for TimerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.simple().fmt(f) }
}

/// What the pool stores about one deadline outside the index of its database. It names no row.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct EventTimer {
    pub id: TimerId,
    pub table: TableRef,
    pub role: String,
    pub at_micros: i64,
    /// Absent for a database of one shard.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default, skip_serializing_if = "DueTarget::is_unsharded"))]
    pub target: DueTarget,
}

#[cfg(test)]
mod tests {
    use super::TimerId;

    #[test]
    fn keyed_names_use_the_custom_uuid_encoding_and_exclude_the_walk_origin() {
        for byte in u8::MIN..=u8::MAX {
            let mut keyed = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
            keyed[6] = byte;
            keyed[8] = !byte;
            let name = TimerId::of_keyed_name(keyed);
            assert_eq!(name.0, uuid::Builder::from_custom_bytes(keyed).into_uuid());
            assert_eq!(TimerId::of_keyed_name(*name.as_bytes()), name);
        }
        assert!(TimerId::of_keyed_name([0; 16]) > TimerId::first());
    }

    #[test]
    fn timer_names_accept_only_the_simple_lowercase_spelling() {
        let id = TimerId::of_test(0x0123456789abcdef_fedcba9876543210);
        let name = "0123456789abcdeffedcba9876543210";
        assert_eq!(id.to_string(), name);
        assert_eq!(TimerId::parse(name), Some(id));
        assert_eq!(TimerId::parse(&name.to_uppercase()), None);
        assert_eq!(TimerId::parse("01234567-89ab-cdef-fedc-ba9876543210"), None);
        assert_eq!(TimerId::parse("0123456789abcdeffedcba987654321g"), None);
        assert_eq!(TimerId::parse(&TimerId::first().to_string()), Some(TimerId::first()));
    }
}
