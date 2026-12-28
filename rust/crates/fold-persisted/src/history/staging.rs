//! The checkpointed pointer to open publications. Row staging and read cuts are independent of this register.

use std::{collections::BTreeSet, num::NonZeroU64};

use prost::Message as _;
use rtdb_cow_tree::cow_page::RootRef;
use rtdb_storage_encoding::{hash::Digest, schema::{Schema, SchemaId}, key_id::{ProtectedUnits, KeyId}};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use crate::{proto, schemas::{STAGING_ROOT_EDIT_ID, STAGING_ROOT_EDIT_NAME, STAGING_ROOT_ID, STAGING_ROOT_NAME}};

mod body;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod custody;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod extensions;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fold_evidence;
mod fold_set;
mod objects;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pages;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod staging_step;
use staging_step::{self as step, Cause, Ending, Restored, Shape};
pub use custody::{unit_custody_address, unit_custody_key, staging_range};
pub use fold_set::StagedFoldSet;
pub use objects::StagingPageReader;

mod part_proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.tx.rs"));
}

/// One leaf in the staged-publication directory.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StagingPartRef {
    body: PartBody,
    /// The commitment to the body under `salt` ([`StagingPartRef::commit_body`]). It outlives the leaf in the manifest of a
    /// release row and in a Publish receipt's intent, beside the publication's retry key.
    pub digest: Digest,
    /// Drawn at random by the Stage that wrote the leaf. Whoever knows it can test guesses of the body, so only the leaf
    /// holds it, and it goes with the leaf.
    pub salt: [u8; 32],
    pub body_bytes: u64,
    pub unchanged_prefix: Option<StagedUnchangedPrefix>,
    pub decision_fold_set: Option<StagedFoldSet>,
    pub lease_until: Option<Timestamp>,
}

impl StagingPartRef {
    /// The same charge is computed before allocation and on every opened
    /// part. Presence of an empty nested message still requires framing.
    pub fn charge_extensions(
        body_bytes: u64, protected: bool, prefix: Option<&StagedUnchangedPrefix>,
        fold: Option<&StagedFoldSet>, leased: bool,
    ) -> Option<u64> {
        extensions::charge(
            body_bytes, protected, prefix.map(|p| p.wire().encoded_len() as u64),
            fold.map(|f| f.wire().encoded_len() as u64), leased,
        )
    }

    pub fn extension_bytes(&self) -> Option<u64> {
        Self::charge_extensions(
            self.body_bytes, matches!(self.body, PartBody::Protected { .. }), self.unchanged_prefix.as_ref(),
            self.decision_fold_set.as_ref(), self.lease_until.is_some(),
        )
    }

    pub fn renewal_growth(&self) -> u64 {
        extensions::renewal_growth(self.lease_until.is_some())
    }

    /// A clear tree never carries protected units.
    pub fn units(&self) -> &BTreeSet<KeyId> {
        static EMPTY: BTreeSet<KeyId> = BTreeSet::new();
        match &self.body {
            PartBody::Tree(_) => &EMPTY,
            PartBody::Protected { units, .. } => units.units(),
        }
    }
}

/// A checked prefix of the named part's Unchanged and Absent guards, at its staged predecessor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StagedUnchangedPrefix {
    pub through: u64,
    pub mask: Digest,
    pub guards: BTreeSet<u32>,
    pub absent_guards: BTreeSet<u32>,
}

impl StagedUnchangedPrefix {
    fn wire(&self) -> part_proto::publication_part_ref::UnchangedPrefix {
        part_proto::publication_part_ref::UnchangedPrefix {
            through: Some(self.through),
            mask: Some(self.mask.to_vec()),
            guards: self.guards.iter().copied().collect(),
            absent_guards: self.absent_guards.iter().copied().collect(),
        }
    }

    fn from_wire(wire: part_proto::publication_part_ref::UnchangedPrefix) -> Result<Self> {
        if !guards_stand(&wire.guards, &wire.absent_guards) { return Err(invalid()); }
        Ok(Self {
            through: wire.through.ok_or_else(invalid)?,
            mask: sized(wire.mask)?,
            guards: wire.guards.into_iter().collect(),
            absent_guards: wire.absent_guards.into_iter().collect(),
        })
    }
}

fn guards_stand(present: &[u32], absent: &[u32]) -> bool {
    let climbs = |guards: &[u32]| rtdb_storage_encoding::rows::climbs(guards, |left, right| left < right);
    let shared = absent.iter().any(|guard| present.binary_search(guard).is_ok());
    step::guards_stand(present.len(), absent.len(), climbs(present), climbs(absent), shared)
}

/// A commitment or a salt, whose field has exactly 32 bytes.
fn sized(field: Option<Vec<u8>>) -> Result<[u8; 32]> {
    field.and_then(|bytes| bytes.try_into().ok()).ok_or_else(invalid)
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum PartBody {
    Tree(RootRef),
    Protected { chunks: Vec<RootRef>, units: ProtectedUnits },
}

impl StagingPartRef {
    pub fn encode(&self) -> Vec<u8> {
        let (root, protected_pages) = match &self.body {
            PartBody::Tree(root) => (Some(root.encode()), Vec::new()),
            PartBody::Protected { chunks, .. } => (None, chunks.iter().map(RootRef::encode).collect()),
        };
        part_proto::PublicationPartRef {
            root,
            digest: Some(self.digest.to_vec()),
            body_bytes: Some(self.body_bytes),
            units: self.units().iter().map(|unit| unit.0.to_vec()).collect(),
            protected_pages,
            unchanged_prefix: self.unchanged_prefix.as_ref().map(StagedUnchangedPrefix::wire),
            decision_fold_set: self.decision_fold_set.as_ref().map(StagedFoldSet::wire),
            lease_until_micros: self.lease_until.map(|time| time.0),
            salt: Some(self.salt.to_vec()),
        }.encode_to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let wire = part_proto::PublicationPartRef::decode(bytes).map_err(|_| invalid())?;
        let units: BTreeSet<_> = wire.units.into_iter().map(|unit| unit.try_into().map(KeyId).map_err(|_| invalid())).collect::<Result<_>>()?;
        let body_bytes = wire.body_bytes.ok_or_else(invalid)?;
        let body = match (wire.root, ProtectedUnits::new(units)) {
            (Some(root), None) if wire.protected_pages.is_empty() => PartBody::Tree(RootRef::decode(&root)?),
            (None, Some(units)) => {
                let pages = wire.protected_pages.into_iter().map(|page| RootRef::decode(&page)).collect::<Result<Vec<_>>>()?;
                body::validate_protected_pages(body_bytes, &pages)?;
                PartBody::Protected { chunks: pages, units }
            }
            _ => return Err(invalid()),
        };
        let part = Self {
            body,
            digest: sized(wire.digest)?,
            salt: sized(wire.salt)?,
            body_bytes,
            unchanged_prefix: wire.unchanged_prefix.map(StagedUnchangedPrefix::from_wire).transpose()?,
            decision_fold_set: wire.decision_fold_set.map(StagedFoldSet::from_wire).transpose()?,
            lease_until: wire.lease_until_micros.map(Timestamp),
        };
        if part.encode() != bytes { return Err(invalid()); }
        Ok(part)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct OpenStaging {
    directory: RootRef,
    charged_bytes: NonZeroU64,
    unit_custody: Option<RootRef>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StagingRoot {
    open: Option<OpenStaging>,
    release_ledger: Option<RootRef>,
}

impl StagingRoot {
    pub(crate) fn restore_snapshot(snapshots: &rtdb_history::Entry) -> Result<Self> {
        let root = snapshots.decode_section::<Self>()?;
        match step::restored(root.as_ref().map(|root| *root == Self::EMPTY)) {
            Restored::Refused => Err(super::invalid("The staging root snapshot records an empty directory")),
            Restored::Held | Restored::Absent => Ok(root.unwrap_or(Self::EMPTY)),
        }
    }

    pub const EMPTY: Self = Self { open: None, release_ledger: None };

    pub fn new(
        directory: Option<RootRef>, charged_bytes: u64, release_ledger: Option<RootRef>, unit_custody: Option<RootRef>,
    ) -> Result<Self> {
        if step::shape(directory.is_some(), charged_bytes, unit_custody.is_some()) == Shape::Refused { return Err(invalid()); }
        let open = directory.zip(NonZeroU64::new(charged_bytes))
            .map(|(directory, charged_bytes)| OpenStaging { directory, charged_bytes, unit_custody });
        Ok(Self { open, release_ledger })
    }

    pub fn directory(&self) -> Option<&RootRef> { self.open.as_ref().map(|open| &open.directory) }

    pub fn release_ledger(&self) -> Option<&RootRef> { self.release_ledger.as_ref() }

    pub fn unit_custody(&self) -> Option<&RootRef> { self.open.as_ref().and_then(|open| open.unit_custody.as_ref()) }

    pub fn charged_bytes(&self) -> u64 {
        step::charged(self.open.as_ref().map(|open| open.charged_bytes.get()))
    }

    pub fn with_releases(self, release_ledger: Option<RootRef>) -> Self { Self { release_ledger, ..self } }

    pub(crate) fn without_pending(&self) -> Self {
        Self { open: None, release_ledger: self.release_ledger.clone() }
    }

    fn wire(&self) -> proto::StagingRoot {
        proto::StagingRoot {
            directory: self.directory().map(RootRef::encode),
            charged_bytes: Some(self.charged_bytes()),
            release_ledger: self.release_ledger().map(RootRef::encode),
            unit_custody: self.unit_custody().map(RootRef::encode),
        }
    }

    fn from_wire(wire: proto::StagingRoot) -> Result<Self> {
        Self::new(
            wire.directory.as_deref().map(RootRef::decode).transpose()?,
            wire.charged_bytes.ok_or_else(invalid)?,
            wire.release_ledger.as_deref().map(RootRef::decode).transpose()?,
            wire.unit_custody.as_deref().map(RootRef::decode).transpose()?,
        )
    }

}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StagingDisposition {
    /// Its caller gave the publication up.
    Abandoned,
    /// An erase took a unit that one of its parts carried.
    Erased,
    /// A restore cleared the directory.
    Restored { cap: u64 },
    /// The lease of one of its parts ended.
    Lapsed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StagingRelease {
    pub manifest: Digest,
    pub released_bytes: NonZeroU64,
    pub position: u64,
    pub decided_at: Timestamp,
    pub disposition: StagingDisposition,
}

impl StagingDisposition {
    fn ending(self) -> Ending {
        match self {
            Self::Abandoned => Ending::Abandoned,
            Self::Erased => Ending::Erased,
            Self::Restored { cap } => Ending::Restored(cap),
            Self::Lapsed => Ending::Lapsed,
        }
    }

    fn of(ending: Ending) -> Self {
        match ending {
            Ending::Abandoned => Self::Abandoned,
            Ending::Erased => Self::Erased,
            Ending::Restored(cap) => Self::Restored { cap },
            Ending::Lapsed => Self::Lapsed,
        }
    }
}

fn disposition_of(cause: Cause) -> proto::staging_release::Disposition {
    use proto::staging_release::Disposition;
    match cause {
        Cause::Abandoned => Disposition::Abandoned,
        Cause::Erased => Disposition::Erased,
        Cause::Restored => Disposition::Restored,
        Cause::Lapsed => Disposition::Lapsed,
    }
}

/// The cause that a receipt names, or `None` where it names none.
fn cause_of(disposition: i32) -> Option<Cause> {
    [Cause::Abandoned, Cause::Erased, Cause::Restored, Cause::Lapsed].into_iter()
        .find(|cause| i32::from(disposition_of(*cause)) == disposition)
}

impl StagingRelease {
    pub fn encode(self) -> Vec<u8> {
        let (cause, restore_cap) = step::recorded(self.disposition.ending());
        proto::StagingRelease {
            manifest: Some(self.manifest.to_vec()),
            released_bytes: Some(self.released_bytes.get()),
            position: Some(self.position),
            decided_at_micros: Some(self.decided_at.0),
            disposition: disposition_of(cause).into(),
            restore_cap,
        }.encode_to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let receipt = proto::StagingRelease::decode(bytes).map_err(|_| invalid())?;
        let position = step::placed(receipt.position).ok_or_else(invalid)?;
        let cause = cause_of(receipt.disposition).ok_or_else(invalid)?;
        let disposition = step::ending(cause, receipt.restore_cap, position).map(StagingDisposition::of).ok_or_else(invalid)?;
        let receipt = Self {
            manifest: sized(receipt.manifest)?,
            released_bytes: receipt.released_bytes.and_then(NonZeroU64::new).ok_or_else(invalid)?,
            position,
            decided_at: Timestamp(receipt.decided_at_micros.ok_or_else(invalid)?),
            disposition,
        };
        if receipt.encode() != bytes { return Err(invalid()); }
        Ok(receipt)
    }
}

impl Schema for StagingRoot {
    const NAME: &'static str = STAGING_ROOT_NAME;
    const ID: SchemaId = STAGING_ROOT_ID;

    fn encode(&self) -> Result<Vec<u8>> { Ok(self.wire().encode_to_vec()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::from_wire(proto::StagingRoot::decode(bytes).map_err(|_| invalid())?)
    }
}

/// One compare-and-swap of the staging directory and its stock balance at the writer's order point.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StagingRootEdit {
    pub predecessor: StagingRoot,
    pub next: StagingRoot,
    time: Option<StageDecisionTime>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct StageDecisionTime {
    at: Timestamp,
    lease_cutoff: Option<Timestamp>,
}

impl StagingRootEdit {
    pub fn new(predecessor: StagingRoot, next: StagingRoot) -> Self {
        Self { predecessor, next, time: None }
    }

    pub fn at_stage_decision(mut self, at: Timestamp, lease_cutoff: Option<Timestamp>) -> Result<Self> {
        if !step::before_cutoff(at.0, lease_cutoff.map(|cutoff| cutoff.0)) { return Err(invalid()); }
        self.time = Some(StageDecisionTime { at, lease_cutoff });
        Ok(self)
    }

    pub fn decision_time(&self) -> Option<Timestamp> { self.time.map(|time| time.at) }

    /// Whether the edit only takes releases out of the ledger: it decides nothing, and every staged part, its charge and
    /// its custody stay as they are. Recording a release ends a staged part, so an edit that adds one is not of this form.
    pub fn only_expires_releases(&self) -> bool {
        step::only_expires(
            self.time.is_some(), self.next.open == self.predecessor.open,
            self.predecessor.release_ledger.is_some(), self.next.release_ledger == self.predecessor.release_ledger,
        )
    }

    pub fn apply(self, held: &StagingRoot) -> Result<StagingRoot> {
        if &self.predecessor != held || (self.next == self.predecessor && self.time.is_none()) {
            return Err(invalid());
        }
        Ok(self.next)
    }

}

impl Schema for StagingRootEdit {
    const NAME: &'static str = STAGING_ROOT_EDIT_NAME;
    const ID: SchemaId = STAGING_ROOT_EDIT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::StagingRootEdit {
            predecessor: Some(self.predecessor.wire()), next: Some(self.next.wire()),
            decision_micros: self.decision_time().map(|at| at.0),
            lease_cutoff_micros: self.time.and_then(|time| time.lease_cutoff).map(|cutoff| cutoff.0),
            unbounded_time: self.time.filter(|time| time.lease_cutoff.is_none()).map(|_| true),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::StagingRootEdit::decode(bytes).map_err(|_| invalid())?;
        let edit = Self::new(
            StagingRoot::from_wire(wire.predecessor.ok_or_else(invalid)?)?,
            StagingRoot::from_wire(wire.next.ok_or_else(invalid)?)?,
        );
        match (wire.decision_micros, wire.lease_cutoff_micros, wire.unbounded_time) {
            (Some(at), Some(cutoff), None) => edit.at_stage_decision(Timestamp(at), Some(Timestamp(cutoff))),
            (Some(at), None, Some(true)) => edit.at_stage_decision(Timestamp(at), None),
            (None, None, None) => Ok(edit),
            _ => Err(invalid()),
        }
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SECTION, "Invalid staged-publication directory transition")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cow_tree::cow_page::{PageDigest, RootParts};
    use rtdb_storage_encoding::object::PhysicalObjectName;
    use rtdb_storage_encoding::schema::Framed;

    #[test]
    fn staging_reach_opens_the_directory_without_opening_other_registers() -> Result<()> {
        use rtdb_history::Entry;

        let directory = RootRef::try_from(RootParts {
            address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
            digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
        }).unwrap();
        let staged = StagingRoot::new(Some(directory), 2048, None, None)?;
        let unrelated = Framed::from_parts("test.uninstalled".into(), SchemaId([2; 32]), vec![0xff]);
        let snapshots = Entry::new(vec![Framed::encode(&staged)?, unrelated])?;
        assert_eq!(StagingRoot::restore_snapshot(&snapshots)?, staged);

        let empty = Framed::encode(&StagingRoot::EMPTY)?;
        assert_eq!(StagingRoot::restore_snapshot(&Entry::new(vec![empty])?).unwrap_err().code, crate::errors::INVALID_FOLD);
        Ok(())
    }

    #[test]
    fn replay_refuses_a_renewal_omitting_its_recorded_cutoff() -> Result<()> {
        let directory = |sequence| RootRef::try_from(RootParts {
            address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence },
            digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
        }).unwrap();
        let held = StagingRoot::new(Some(directory(3)), 2048, None, None)?;
        let renewed = StagingRoot::new(Some(directory(4)), 2048, None, None)?;
        let open = Framed::encode(&StagingRootEdit::new(StagingRoot::EMPTY, held.clone()))?;
        let head = crate::history::DbHead::genesis([1; 16]).fold_control(&open, 1)?;
        let renewal = StagingRootEdit::new(held.clone(), renewed.clone()).at_stage_decision(Timestamp(20), Some(Timestamp(30)))?;
        let section = Framed::encode(&renewal)?;
        assert_eq!(head.clone().fold_control(&section, 2)?.staging_root(), &renewed);

        let mut wire = proto::StagingRootEdit::decode(renewal.encode()?.as_slice()).unwrap();
        wire.lease_cutoff_micros = None;
        let omitted = Framed::from_parts(StagingRootEdit::NAME.into(), StagingRootEdit::ID, wire.encode_to_vec());
        assert_eq!(head.clone().fold_control(&omitted, 2).unwrap_err().code, crate::errors::INVALID_SECTION);
        assert_eq!(head.staging_root(), &held);
        Ok(())
    }

    #[test]
    fn retired_staging_ids_cannot_install_either_root() -> Result<()> {
        let directory = RootRef::try_from(RootParts {
            address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
            digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
        }).unwrap();
        let staged = StagingRoot::new(Some(directory.clone()), 2048, None, Some(directory.clone()))?;
        let release_ledger = StagingRoot::new(None, 0, Some(directory), None)?;
        let edit = StagingRootEdit::new(staged.clone(), release_ledger.clone());
        let staged_bytes = staged.encode()?;
        let release_ledger_bytes = release_ledger.encode()?;
        let edit_bytes = edit.encode()?;
        for id in [
            SchemaId([
                0xf1, 0xb2, 0xd2, 0x8d, 0x15, 0x1a, 0xf3, 0x2c, 0xc3, 0xd2, 0x12, 0x1a, 0xe9, 0x99, 0x68, 0x90,
                0x4f, 0x3b, 0xc0, 0x48, 0x49, 0x77, 0xd6, 0xe3, 0x72, 0xf5, 0xcb, 0xd7, 0x0a, 0x0c, 0x31, 0xc9,
            ]),
            SchemaId([
                0x13, 0x23, 0xe6, 0x9e, 0xbd, 0xf2, 0x0e, 0xfa, 0xe8, 0x05, 0x1f, 0x64, 0xd4, 0x11, 0xed, 0xa8,
                0x42, 0x1b, 0x25, 0x2f, 0x78, 0x0d, 0x9a, 0xf8, 0xbd, 0x69, 0x36, 0x96, 0x0c, 0x98, 0x44, 0xb9,
            ]),
        ] {
            for bytes in [&staged_bytes, &release_ledger_bytes] {
                let snapshot = Framed::from_parts(StagingRoot::NAME.into(), id, bytes.to_vec());
                assert_eq!(snapshot.decode::<StagingRoot>().unwrap_err().code, rtdb_value::errors::BEHIND_SCHEMA);
            }
            let frame = Framed::from_parts(StagingRootEdit::NAME.into(), id, edit_bytes.clone());
            assert_eq!(frame.decode::<StagingRootEdit>().unwrap_err().code, rtdb_value::errors::BEHIND_SCHEMA);
        }
        Ok(())
    }

    #[test]
    fn a_staging_part_reference_preserves_the_original_transaction_wire() {
        let root = RootRef::try_from(RootParts {
            address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
            digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
        }).unwrap();
        let address = root.encode();
        let mut original = vec![0x0a, u8::try_from(address.len()).unwrap()];
        assert!(original[1] < 128);
        original.extend_from_slice(&address);
        original.extend_from_slice(&[0x12, 32]);
        original.extend_from_slice(&[5; 32]);
        original.extend_from_slice(&[0x18, 19]);
        original.extend_from_slice(&[0x4a, 32]);
        original.extend_from_slice(&[6; 32]);
        let part = StagingPartRef { body: PartBody::Tree(root), digest: [5; 32], salt: [6; 32], body_bytes: 19,
            unchanged_prefix: None, decision_fold_set: None, lease_until: None };
        assert_eq!(StagingPartRef::decode(&original).unwrap(), part);
        assert_eq!(part.encode(), original);
        assert!(part.units().is_empty());
        let mut mixed = part_proto::PublicationPartRef::decode(original.as_slice()).unwrap();
        mixed.units.push(vec![1; 32]);
        assert!(StagingPartRef::decode(&mixed.encode_to_vec()).is_err());
        let unsalted = original.len() - 34;
        assert!(StagingPartRef::decode(&original[..unsalted]).is_err());
    }

    #[test]
    fn a_staged_guard_prefix_is_canonical_and_charged_as_part_of_the_reference() {
        let part = StagingPartRef {
            body: PartBody::Tree(RootRef::try_from(RootParts {
                address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
                digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
            }).unwrap()),
            digest: [5; 32], salt: [6; 32], body_bytes: 19, unchanged_prefix: None, decision_fold_set: None, lease_until: None,
        };
        let prefix = StagedUnchangedPrefix { through: 7, mask: [8; 32], guards: [0, 7, 192].into(), absent_guards: [2, 6].into() };
        let with_prefix = StagingPartRef { unchanged_prefix: Some(prefix), ..part.clone() };
        let encoded = with_prefix.encode();
        assert_eq!(encoded.len() as u64 - part.encode().len() as u64, with_prefix.extension_bytes().unwrap());
        assert_eq!(StagingPartRef::decode(&encoded).unwrap(), with_prefix);
        let mut wire = part_proto::PublicationPartRef::decode(encoded.as_slice()).unwrap();
        wire.unchanged_prefix.as_mut().unwrap().guards.push(0);
        assert!(StagingPartRef::decode(&wire.encode_to_vec()).is_err());
        let mut wire = part_proto::PublicationPartRef::decode(encoded.as_slice()).unwrap();
        wire.unchanged_prefix.as_mut().unwrap().absent_guards.push(7);
        assert!(StagingPartRef::decode(&wire.encode_to_vec()).is_err());
    }

    #[test]
    fn a_staged_fold_set_round_trips_as_part_of_the_authenticated_charge() {
        let part = StagingPartRef {
            body: PartBody::Tree(RootRef::try_from(RootParts {
                address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
                digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
            }).unwrap()),
            digest: [5; 32], salt: [6; 32], body_bytes: 19, unchanged_prefix: None, decision_fold_set: None, lease_until: None,
        };
        let fold_set = StagedFoldSet::capture([12], Some(11), rtdb_fold_core::erasure::LedgerMark(vec![([6; 16], None)])).unwrap();
        let recorded = StagingPartRef { decision_fold_set: Some(fold_set), ..part.clone() };
        let encoded = recorded.encode();
        assert_eq!(encoded.len() as u64 - part.encode().len() as u64, recorded.extension_bytes().unwrap());
        assert_eq!(StagingPartRef::decode(&encoded).unwrap(), recorded);
        assert_eq!(StagingPartRef::decode(&part.encode()).unwrap(), part);
        let empty_fold = StagedFoldSet::capture([], None, rtdb_fold_core::erasure::LedgerMark(vec![])).unwrap();
        let held = StagingPartRef { decision_fold_set: Some(empty_fold), ..part.clone() };
        assert_eq!(held.extension_bytes(), Some(2));
        let leased = StagingPartRef { lease_until: Some(Timestamp(i64::MAX)), ..held.clone() };
        assert_eq!(held.renewal_growth(), 9);
        assert_eq!(leased.renewal_growth(), 0);
        assert_eq!(leased.extension_bytes(), Some((leased.encode().len() - part.encode().len()) as u64));
    }

    #[test]
    fn a_staging_directory_survives_a_checkpoint_without_advancing_the_row_cut() {
        use crate::{catalog::roots::base_inventory, history::{DbHead, control_section}, sections::HistoryPin};

        let initial = DbHead::genesis([1; 16]).witnessed(Timestamp(10));
        let directory = RootRef::try_from(RootParts {
            address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
            digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
        }).unwrap();
        let custody = RootRef::try_from(RootParts { digest: PageDigest([8; 32]), ..(*directory).clone() }).unwrap();
        let held = StagingRoot::new(Some(directory.clone()), 2048, None, Some(custody)).unwrap();
        let stage = StagingRootEdit::new(StagingRoot::EMPTY, held.clone());
        let pin = HistoryPin {
            name: "reader".into(), time: 10, expires: 100, after: None, original_at: None, cursor_started: None, class: rtdb_history::history_pin::PinClass::Read,
            settling: None, account: None,
        };
        let head = initial.fold_control(&control_section(&pin), 6).unwrap()
            .fold_control(&control_section(&stage), 7).unwrap();
        assert_eq!(head.head(), initial.head());
        assert_eq!(head.index().history_pin("reader").unwrap().at, Some(6));
        let recovered = DbHead::restore(&head.snapshots().unwrap(), &base_inventory()).unwrap();
        assert_eq!(recovered.staging_root(), &held);
        assert!(recovered.fold_control(&control_section(&stage), 8).is_err());
        let retained = StagingRoot::new(None, 0, Some(directory), None).unwrap();
        let abandon = StagingRootEdit::new(held, retained.clone());
        let head = recovered.fold_control(&control_section(&abandon), 8).unwrap();
        assert_eq!(head.staging_root().charged_bytes(), 0);
        assert_eq!(head.head(), initial.head());
        let recovered = DbHead::restore(&head.snapshots().unwrap(), &base_inventory()).unwrap();
        assert_eq!(recovered.staging_root(), &retained);
    }
}
