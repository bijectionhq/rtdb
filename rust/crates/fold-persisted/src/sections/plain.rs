//! The sections whose message holds only numbers and digests, each required, with their bytes ([`super::fields`]).
//! The Verus area is `section_fields`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::{DatabaseId, Version};
use rtdb_storage_encoding::proto_field::FieldError;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use crate::sections::fields::{one, one_form, three, two};
use crate::sections::fields::{read_one, read_three, read_two, write_one, write_three, write_two};

/// A request refused definitely with no receipt: the pins it arms settle as its refusal settles them, and the request is
/// fenced until the latest expiry among the placements this frees (`DbHead::pin_request_refused`).
/// `request` is the settling digest of its transaction key (`rtdb_history::history_pin::settling_key`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct HistoryPinRequestRefused {
    pub request: [u8; 32],
}

#[cfg(verus_keep_ghost)]
verus! {
impl HistoryPinRequestRefused {
    /// The section's bytes.
    pub open spec fn image(self) -> Seq<u8> { one(self.request) }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HistoryPinRequestRefused {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.image()))]
    pub(crate) fn payload(&self) -> Vec<u8> { write_one(self.request) }

    /// Reads exactly the bytes that [`Self::payload`] writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(section) ==> section.image() == bytes@,
        out is Err ==> forall|section: Self| (#[trigger] section.image()) != bytes@,
    ))]
    pub(crate) fn read_payload(bytes: &[u8]) -> Result<Self, FieldError> {
        let request = read_one(bytes)?;
        Ok(Self { request })
    }
}

/// Sets the database's history retention window in microseconds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct HistoryWindow {
    pub micros: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
impl HistoryWindow {
    /// The section's bytes.
    pub open spec fn image(self) -> Seq<u8> { one(self.micros) }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HistoryWindow {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.image()))]
    pub(crate) fn payload(&self) -> Vec<u8> { write_one(self.micros) }

    /// Reads exactly the bytes that [`Self::payload`] writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(section) ==> section.image() == bytes@,
        out is Err ==> forall|section: Self| (#[trigger] section.image()) != bytes@,
    ))]
    pub(crate) fn read_payload(bytes: &[u8]) -> Result<Self, FieldError> {
        let micros = read_one(bytes)?;
        Ok(Self { micros })
    }
}

/// Raises the database's history floor to its batch at `position`, whose system time is `time` (microseconds): reads
/// below it are refused `CutRetired` from the record on, and the history below it becomes collectable. A raise is
/// monotone: the head refuses one that does not lie above the floor it raised last (spec/history.allium `RaiseFloor`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct HistoryFloorRaised {
    pub position: Version,
    pub time: i64,
}

#[cfg(verus_keep_ghost)]
verus! {
impl HistoryFloorRaised {
    /// The section's bytes.
    pub open spec fn image(self) -> Seq<u8> { two(self.position.0, self.time) }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HistoryFloorRaised {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.image()))]
    pub(crate) fn payload(&self) -> Vec<u8> { write_two(self.position.0, self.time) }

    /// Reads exactly the bytes that [`Self::payload`] writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(section) ==> section.image() == bytes@,
        out is Err ==> forall|section: Self| (#[trigger] section.image()) != bytes@,
    ))]
    pub(crate) fn read_payload(bytes: &[u8]) -> Result<Self, FieldError> {
        let (position, time) = read_two(bytes)?;
        Ok(Self { position: Version(position), time })
    }
}

/// Records that an erase keyring swap punctured objects for the erase at `erase` in `issuer`'s lineage.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Punctured {
    pub issuer: DatabaseId,
    pub erase: Version,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Punctured {
    /// The section's bytes.
    pub open spec fn image(self) -> Seq<u8> { two(self.issuer.0, self.erase.0) }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Punctured {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.image()))]
    pub(crate) fn payload(&self) -> Vec<u8> { write_two(self.issuer.0, self.erase.0) }

    /// Reads exactly the bytes that [`Self::payload`] writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(section) ==> section.image() == bytes@,
        out is Err ==> forall|section: Self| (#[trigger] section.image()) != bytes@,
    ))]
    pub(crate) fn read_payload(bytes: &[u8]) -> Result<Self, FieldError> {
        let (issuer, erase) = read_two(bytes)?;
        Ok(Self { issuer: DatabaseId(issuer), erase: Version(erase) })
    }
}

/// Coverage names a physical publication, even on a stream with a version offset.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RootCovered {
    pub publication: u64,
    pub through: u64,
    pub root: [u8; 32],
}

#[cfg(verus_keep_ghost)]
verus! {
impl RootCovered {
    /// The section's bytes.
    pub open spec fn image(self) -> Seq<u8> { three(self.publication, self.through, self.root) }

    /// A publication covers only what stands before it.
    pub open spec fn preceding(self) -> bool { self.through < self.publication }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootCovered {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> self.preceding(),
        out matches Some(bytes) ==> bytes@ == self.image(),
    ))]
    pub(crate) fn payload(&self) -> Option<Vec<u8>> {
        if self.through >= self.publication { return None; }
        Some(write_three(self.publication, self.through, self.root))
    }

    /// Reads exactly the bytes that [`Self::payload`] writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(section) ==> section.preceding() && section.image() == bytes@,
        out is Err ==> forall|section: Self| section.preceding() ==> (#[trigger] section.image()) != bytes@,
    ))]
    pub(crate) fn read_payload(bytes: &[u8]) -> Result<Self, FieldError> {
        let (publication, through, root) = read_three(bytes)?;
        if through >= publication {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|section: Self| section.preceding() implies (#[trigger] section.image()) != bytes@ by {
                    one_form((publication, through, root), (section.publication, section.through, section.root));
                }
            }
            return Err(FieldError::Malformed(16));
        }
        Ok(Self { publication, through, root })
    }
}
