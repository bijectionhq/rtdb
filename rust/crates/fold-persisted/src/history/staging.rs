//! The checkpointed pointer to open publications. Row staging and read cuts are independent of this register.

use std::{collections::BTreeSet, num::NonZeroU64};

use prost::Message as _;
use rtdb_format::cow_page::RootRef;
use rtdb_value::{error::{Anomaly, Result}, hash::Digest, schema::{Ancestor, Schema, SchemaId}, timestamp::Timestamp, unit_digest::UnitDigest};

use crate::{proto, schemas::{STAGING_ROOT_EDIT_ID, STAGING_ROOT_EDIT_NAME, STAGING_ROOT_ID, STAGING_ROOT_NAME}};

mod body;
mod fold_set;
mod objects;
pub use fold_set::StagedFoldSet;
pub use objects::{StagingPageReader, unit_custody_key};

mod part_proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.tx.rs"));
}

/// One leaf in the staged-publication directory.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StagingPartRef {
    body: PartBody,
    pub digest: Digest,
    pub body_bytes: u64,
    pub units: BTreeSet<UnitDigest>,
    pub unchanged_prefix: Option<StagedUnchangedPrefix>,
    pub decision_fold_set: Option<StagedFoldSet>,
    pub lease_until: Option<Timestamp>,
}

impl StagingPartRef {
    pub const LEASE_BYTES: u64 = 9;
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
        if wire.guards.is_empty() && wire.absent_guards.is_empty()
            || wire.guards.windows(2).any(|pair| pair[0] >= pair[1])
            || wire.absent_guards.windows(2).any(|pair| pair[0] >= pair[1])
            || wire.absent_guards.iter().any(|guard| wire.guards.binary_search(guard).is_ok())
        {
            return Err(invalid());
        }
        Ok(Self {
            through: wire.through.ok_or_else(invalid)?,
            mask: wire.mask.and_then(|mask| mask.try_into().ok()).ok_or_else(invalid)?,
            guards: wire.guards.into_iter().collect(),
            absent_guards: wire.absent_guards.into_iter().collect(),
        })
    }

    pub fn charged_bytes(&self) -> u64 {
        // The enclosing protobuf tag and length plus the prefix body.
        let length = self.wire().encoded_len() as u64;
        length + 1 + u64::from(length.ilog2() / 7 + 1)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum PartBody {
    Tree(RootRef),
    Protected(Vec<RootRef>),
}

impl StagingPartRef {
    pub fn encode(&self) -> Vec<u8> {
        let (root, protected_pages) = match &self.body {
            PartBody::Tree(root) => (Some(root.encode()), Vec::new()),
            PartBody::Protected(chunks) => (None, chunks.iter().map(RootRef::encode).collect()),
        };
        part_proto::PublicationPartRef {
            root,
            digest: Some(self.digest.to_vec()),
            body_bytes: Some(self.body_bytes),
            units: self.units.iter().map(|unit| unit.0.to_vec()).collect(),
            protected_pages,
            unchanged_prefix: self.unchanged_prefix.as_ref().map(StagedUnchangedPrefix::wire),
            decision_fold_set: self.decision_fold_set.as_ref().map(StagedFoldSet::wire),
            lease_until_micros: self.lease_until.map(|time| time.0),
        }.encode_to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let wire = part_proto::PublicationPartRef::decode(bytes).map_err(|_| invalid())?;
        let units: BTreeSet<_> = wire.units.into_iter().map(|unit| unit.try_into().map(UnitDigest).map_err(|_| invalid())).collect::<Result<_>>()?;
        let body_bytes = wire.body_bytes.ok_or_else(invalid)?;
        let body = match wire.root {
            Some(root) if wire.protected_pages.is_empty() => PartBody::Tree(RootRef::decode(&root)?),
            None if !units.is_empty() => {
                let pages = wire.protected_pages.into_iter().map(|page| RootRef::decode(&page)).collect::<Result<Vec<_>>>()?;
                body::validate_protected_pages(body_bytes, &pages)?;
                PartBody::Protected(pages)
            }
            _ => return Err(invalid()),
        };
        let part = Self {
            body,
            digest: wire.digest.and_then(|digest| digest.try_into().ok()).ok_or_else(invalid)?,
            body_bytes,
            units,
            unchanged_prefix: wire.unchanged_prefix.map(StagedUnchangedPrefix::from_wire).transpose()?,
            decision_fold_set: wire.decision_fold_set.map(StagedFoldSet::from_wire).transpose()?,
            lease_until: wire.lease_until_micros.map(Timestamp),
        };
        if part.encode() != bytes { return Err(invalid()); }
        Ok(part)
    }
}

// staging.proto at 91d5aea321^, before the abandonment receipt tree.
const STAGING_BEFORE_ABANDON: SchemaId = SchemaId([
    0xf1, 0xb2, 0xd2, 0x8d, 0x15, 0x1a, 0xf3, 0x2c, 0xc3, 0xd2, 0x15, 0x31, 0xde, 0xd1, 0xeb, 0xea,
    0x4f, 0x3b, 0xc0, 0x48, 0x49, 0x77, 0xd6, 0xe3, 0x72, 0xf5, 0xcb, 0xd7, 0x0a, 0x0c, 0x31, 0xc9,
]);

const STAGING_BEFORE_UNIT_CUSTODY: SchemaId = SchemaId([
    0x13, 0x23, 0xe6, 0x9e, 0xbd, 0xf2, 0x0e, 0xfa, 0xe8, 0x05, 0x1f, 0x64, 0xd4, 0x11, 0xed, 0xa8,
    0x42, 0x1b, 0x25, 0x2f, 0x78, 0x0d, 0x9a, 0xf8, 0xbd, 0x69, 0x36, 0x96, 0x0c, 0x98, 0x44, 0xb9,
]);

#[derive(Clone, Debug, Eq, PartialEq)]
struct OpenStaging {
    directory: RootRef,
    charged_bytes: NonZeroU64,
    unit_custody: Option<RootRef>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StagingRoot {
    open: Option<OpenStaging>,
    abandoned: Option<RootRef>,
}

impl StagingRoot {
    pub const EMPTY: Self = Self { open: None, abandoned: None };

    pub fn new(
        directory: Option<RootRef>, charged_bytes: u64, abandoned: Option<RootRef>, unit_custody: Option<RootRef>,
    ) -> Result<Self> {
        let open = match (directory, NonZeroU64::new(charged_bytes)) {
            (None, None) if unit_custody.is_none() => None,
            (Some(directory), Some(charged_bytes)) => Some(OpenStaging { directory, charged_bytes, unit_custody }),
            _ => return Err(invalid()),
        };
        Ok(Self { open, abandoned })
    }

    pub fn directory(&self) -> Option<&RootRef> { self.open.as_ref().map(|open| &open.directory) }

    pub fn abandoned(&self) -> Option<&RootRef> { self.abandoned.as_ref() }

    pub fn unit_custody(&self) -> Option<&RootRef> { self.open.as_ref().and_then(|open| open.unit_custody.as_ref()) }

    pub fn charged_bytes(&self) -> u64 {
        self.open.as_ref().map_or(0, |open| open.charged_bytes.get())
    }

    pub fn with_abandoned(self, abandoned: Option<RootRef>) -> Self { Self { abandoned, ..self } }

    fn wire(&self) -> Result<proto::StagingRoot> {
        let encode = |root: &RootRef| {
            root.validate()?;
            Ok::<_, Anomaly>(root.encode())
        };
        Ok(proto::StagingRoot {
            directory: self.directory().map(encode).transpose()?,
            charged_bytes: Some(self.charged_bytes()),
            abandoned: self.abandoned().map(encode).transpose()?,
            unit_custody: self.unit_custody().map(encode).transpose()?,
        })
    }

    fn from_wire(wire: proto::StagingRoot) -> Result<Self> {
        Self::new(
            wire.directory.as_deref().map(RootRef::decode).transpose()?,
            wire.charged_bytes.ok_or_else(invalid)?,
            wire.abandoned.as_deref().map(RootRef::decode).transpose()?,
            wire.unit_custody.as_deref().map(RootRef::decode).transpose()?,
        )
    }

    fn before_abandon(wire: proto::StagingRoot) -> Result<Self> {
        if wire.abandoned.is_some() { return Err(invalid()); }
        Self::before_unit_custody(wire)
    }

    fn before_unit_custody(wire: proto::StagingRoot) -> Result<Self> {
        if wire.unit_custody.is_some() { return Err(invalid()); }
        Self::from_wire(wire)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StagingAbandonReceipt {
    pub manifest: Digest,
    pub released_bytes: NonZeroU64,
    pub expires_at: Timestamp,
}

impl StagingAbandonReceipt {
    pub fn encode(self) -> Vec<u8> {
        proto::StagingAbandonReceipt {
            manifest: Some(self.manifest.to_vec()),
            released_bytes: Some(self.released_bytes.get()),
            expires_at_micros: Some(self.expires_at.0),
        }.encode_to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let receipt = proto::StagingAbandonReceipt::decode(bytes).map_err(|_| invalid())?;
        let receipt = Self {
            manifest: receipt.manifest.and_then(|digest| digest.try_into().ok()).ok_or_else(invalid)?,
            released_bytes: receipt.released_bytes.and_then(NonZeroU64::new).ok_or_else(invalid)?,
            expires_at: Timestamp(receipt.expires_at_micros.ok_or_else(invalid)?),
        };
        if receipt.encode() != bytes { return Err(invalid()); }
        Ok(receipt)
    }
}

impl Schema for StagingRoot {
    const NAME: &'static str = STAGING_ROOT_NAME;
    const ID: SchemaId = STAGING_ROOT_ID;
    const ANCESTORS: &'static [Ancestor<Self>] = &[
        Ancestor {
            id: STAGING_BEFORE_ABANDON,
            decode_and_upgrade: |bytes| Self::before_abandon(proto::StagingRoot::decode(bytes).map_err(|_| invalid())?),
        },
        Ancestor {
            id: STAGING_BEFORE_UNIT_CUSTODY,
            decode_and_upgrade: |bytes| Self::before_unit_custody(proto::StagingRoot::decode(bytes).map_err(|_| invalid())?),
        },
    ];

    fn encode(&self) -> Result<Vec<u8>> { Ok(self.wire()?.encode_to_vec()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::from_wire(proto::StagingRoot::decode(bytes).map_err(|_| invalid())?)
    }
}

/// One compare-and-swap of the staging directory and its stock balance at the writer's order point.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StagingRootEdit {
    pub predecessor: StagingRoot,
    pub next: StagingRoot,
}

impl StagingRootEdit {
    pub fn apply(self, held: &StagingRoot) -> Result<StagingRoot> {
        if &self.predecessor != held || self.next == self.predecessor { return Err(invalid()); }
        Ok(self.next)
    }

    fn decode_with(bytes: &[u8], root: impl Fn(proto::StagingRoot) -> Result<StagingRoot>) -> Result<Self> {
        let wire = proto::StagingRootEdit::decode(bytes).map_err(|_| invalid())?;
        Ok(Self {
            predecessor: root(wire.predecessor.ok_or_else(invalid)?)?,
            next: root(wire.next.ok_or_else(invalid)?)?,
        })
    }
}

impl Schema for StagingRootEdit {
    const NAME: &'static str = STAGING_ROOT_EDIT_NAME;
    const ID: SchemaId = STAGING_ROOT_EDIT_ID;
    const ANCESTORS: &'static [Ancestor<Self>] = &[
        Ancestor {
            id: STAGING_BEFORE_ABANDON,
            decode_and_upgrade: |bytes| Self::decode_with(bytes, StagingRoot::before_abandon),
        },
        Ancestor {
            id: STAGING_BEFORE_UNIT_CUSTODY,
            decode_and_upgrade: |bytes| Self::decode_with(bytes, StagingRoot::before_unit_custody),
        },
    ];

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::StagingRootEdit {
            predecessor: Some(self.predecessor.wire()?), next: Some(self.next.wire()?),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_with(bytes, StagingRoot::from_wire)
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SECTION, "Invalid staged-publication directory transition")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::cow_page::PageDigest;
    use rtdb_value::object::PhysicalObjectName;
    use rtdb_value::schema::Framed;

    #[test]
    fn a_staging_part_reference_preserves_the_original_transaction_wire() {
        let root = RootRef {
            address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
            digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
        };
        let address = root.encode();
        let mut original = vec![0x0a, u8::try_from(address.len()).unwrap()];
        assert!(original[1] < 128);
        original.extend_from_slice(&address);
        original.extend_from_slice(&[0x12, 32]);
        original.extend_from_slice(&[5; 32]);
        original.extend_from_slice(&[0x18, 19]);
        let part = StagingPartRef { body: PartBody::Tree(root), digest: [5; 32], body_bytes: 19, units: BTreeSet::new(),
            unchanged_prefix: None, decision_fold_set: None, lease_until: None };
        assert_eq!(StagingPartRef::decode(&original).unwrap(), part);
        assert_eq!(part.encode(), original);
    }

    #[test]
    fn a_staged_guard_prefix_is_canonical_and_charged_as_part_of_the_reference() {
        let part = StagingPartRef {
            body: PartBody::Tree(RootRef {
                address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
                digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
            }),
            digest: [5; 32], body_bytes: 19, units: BTreeSet::new(), unchanged_prefix: None, decision_fold_set: None, lease_until: None,
        };
        let prefix = StagedUnchangedPrefix { through: 7, mask: [8; 32], guards: [0, 7, 192].into(), absent_guards: [2, 6].into() };
        let with_prefix = StagingPartRef { unchanged_prefix: Some(prefix.clone()), ..part.clone() };
        let encoded = with_prefix.encode();
        assert_eq!(encoded.len() as u64 - part.encode().len() as u64, prefix.charged_bytes());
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
            body: PartBody::Tree(RootRef {
                address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
                digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
            }),
            digest: [5; 32], body_bytes: 19, units: BTreeSet::new(), unchanged_prefix: None, decision_fold_set: None, lease_until: None,
        };
        let placement = crate::history::ShardPlacement::default().close_units(&[[1; 32]], 12);
        let fold_set = StagedFoldSet::capture(&placement, Some(11), rtdb_fold_core::erasure::LedgerMark(vec![([6; 16], None)])).unwrap();
        let recorded = StagingPartRef { decision_fold_set: Some(fold_set.clone()), ..part.clone() };
        let encoded = recorded.encode();
        assert_eq!(encoded.len() as u64 - part.encode().len() as u64, fold_set.charged_bytes());
        assert_eq!(StagingPartRef::decode(&encoded).unwrap(), recorded);
        assert_eq!(StagingPartRef::decode(&part.encode()).unwrap(), part);
    }

    #[test]
    fn a_staging_directory_survives_a_checkpoint_without_advancing_the_row_cut() {
        use crate::{catalog::roots::host_inventory, history::{DbHead, control_section}, sections::HistoryPin};

        let initial = DbHead::genesis([1; 16]).witnessed(Timestamp(10));
        let directory = RootRef {
            address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
            digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
        };
        let custody = RootRef { digest: PageDigest([8; 32]), ..directory.clone() };
        let held = StagingRoot::new(Some(directory.clone()), 2048, None, Some(custody)).unwrap();
        let stage = StagingRootEdit { predecessor: StagingRoot::EMPTY, next: held.clone() };
        let pin = HistoryPin {
            name: "reader".into(), time: 10, expires: 100, after: None, original_at: None, cursor_started: None,
        };
        let head = initial.fold_control(&control_section(&pin), 6).unwrap()
            .fold_control(&control_section(&stage), 7).unwrap();
        assert_eq!(head.head(), initial.head());
        assert_eq!(head.index().history_pin("reader").unwrap().at, Some(6));
        let recovered = DbHead::restore(&head.snapshots().unwrap(), &host_inventory()).unwrap();
        assert_eq!(recovered.staging_root(), &held);
        assert!(recovered.fold_control(&control_section(&stage), 8).is_err());
        let retained = StagingRoot::new(None, 0, Some(directory), None).unwrap();
        let abandon = StagingRootEdit { predecessor: held, next: retained.clone() };
        let head = recovered.fold_control(&control_section(&abandon), 8).unwrap();
        assert_eq!(head.staging_root().charged_bytes(), 0);
        assert_eq!(head.head(), initial.head());
        let recovered = DbHead::restore(&head.snapshots().unwrap(), &host_inventory()).unwrap();
        assert_eq!(recovered.staging_root(), &retained);
    }

    #[test]
    fn staging_reads_edits_and_snapshots_from_before_abandon_receipts() {
        use crate::{catalog::roots::host_inventory, history::DbHead};
        use rtdb_history::Entry;

        let directory = RootRef {
            address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
            digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
        };
        let previous = StagingRoot::new(Some(directory.clone()), 2048, None, None).unwrap();
        let frame = |edit: &StagingRootEdit| {
            Framed::from_parts(StagingRootEdit::NAME.to_owned(), STAGING_BEFORE_ABANDON, edit.encode().unwrap())
        };
        let admit = StagingRootEdit { predecessor: StagingRoot::EMPTY, next: previous.clone() };
        let head = DbHead::genesis([1; 16]).fold_control(&frame(&admit), 7).unwrap();
        let mut sections = head.snapshots().unwrap().sections().to_vec();
        let staging = sections.iter_mut().find(|section| section.family() == StagingRoot::NAME).unwrap();
        *staging = Framed::from_parts(StagingRoot::NAME.to_owned(), STAGING_BEFORE_ABANDON, previous.encode().unwrap());
        let restored = DbHead::restore(&Entry::new(sections).unwrap(), &host_inventory()).unwrap();
        assert_eq!(restored.staging_root(), &previous);

        let release = StagingRootEdit { predecessor: previous.clone(), next: StagingRoot::EMPTY };
        assert_eq!(restored.fold_control(&frame(&release), 8).unwrap().staging_root(), &StagingRoot::EMPTY);

        let forged = StagingRoot::new(None, 0, Some(directory), None).unwrap();
        let snapshot = Framed::from_parts(StagingRoot::NAME.to_owned(), STAGING_BEFORE_ABANDON, forged.encode().unwrap());
        assert!(snapshot.decode::<StagingRoot>().is_err());
        for edit in [
            StagingRootEdit { predecessor: previous.clone(), next: forged.clone() },
            StagingRootEdit { predecessor: forged, next: previous },
        ] {
            assert!(frame(&edit).decode::<StagingRootEdit>().is_err());
        }
    }

    #[test]
    fn a_staging_snapshot_signed_before_custody_cannot_install_a_custody_tree() {
        let directory = RootRef {
            address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
            digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
        };
        let old = StagingRoot::new(Some(directory.clone()), 2048, None, None).unwrap();
        let forged = StagingRoot::new(Some(directory.clone()), 2048, None, Some(directory)).unwrap();
        let framed = |root: &StagingRoot| Framed::from_parts(StagingRoot::NAME.to_owned(), STAGING_BEFORE_UNIT_CUSTODY, root.encode().unwrap());
        assert_eq!(framed(&old).decode::<StagingRoot>().unwrap(), old);
        assert!(framed(&forged).decode::<StagingRoot>().is_err());
        let edit = StagingRootEdit { predecessor: old, next: forged };
        let framed = Framed::from_parts(StagingRootEdit::NAME.to_owned(), STAGING_BEFORE_UNIT_CUSTODY, edit.encode().unwrap());
        assert!(framed.decode::<StagingRootEdit>().is_err());
    }
}
