//! The checkpointed pointer to open publications. Row staging and read cuts are independent of this register.

use std::num::NonZeroU64;

use prost::Message as _;
use rtdb_format::cow_page::RootRef;
use rtdb_value::{error::{Anomaly, Result}, hash::Digest, schema::{Ancestor, Schema, SchemaId}, timestamp::Timestamp};

use crate::{proto, schemas::{STAGING_ROOT_EDIT_ID, STAGING_ROOT_EDIT_NAME, STAGING_ROOT_ID, STAGING_ROOT_NAME}};

mod body;
mod objects;
pub use objects::StagingPageReader;

mod part_proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.tx.rs"));
}

/// One leaf in the staged-publication directory.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StagingPartRef {
    pub root: RootRef,
    pub digest: Digest,
    pub body_bytes: u64,
}

impl StagingPartRef {
    pub fn encode(&self) -> Vec<u8> {
        part_proto::PublicationPartRef {
            root: Some(self.root.encode()),
            digest: Some(self.digest.to_vec()),
            body_bytes: Some(self.body_bytes),
        }.encode_to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let wire = part_proto::PublicationPartRef::decode(bytes).map_err(|_| invalid())?;
        let part = Self {
            root: RootRef::decode(&wire.root.ok_or_else(invalid)?)?,
            digest: wire.digest.and_then(|digest| digest.try_into().ok()).ok_or_else(invalid)?,
            body_bytes: wire.body_bytes.ok_or_else(invalid)?,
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

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StagingRoot {
    open: Option<(RootRef, NonZeroU64)>,
    abandoned: Option<RootRef>,
}

impl StagingRoot {
    pub const EMPTY: Self = Self { open: None, abandoned: None };

    pub fn new(directory: Option<RootRef>, charged_bytes: u64, abandoned: Option<RootRef>) -> Result<Self> {
        let open = match (directory, NonZeroU64::new(charged_bytes)) {
            (None, None) => None,
            (Some(directory), Some(bytes)) => Some((directory, bytes)),
            _ => return Err(invalid()),
        };
        Ok(Self { open, abandoned })
    }

    pub fn directory(&self) -> Option<&RootRef> { self.open.as_ref().map(|(root, _)| root) }

    pub fn abandoned(&self) -> Option<&RootRef> { self.abandoned.as_ref() }

    pub fn charged_bytes(&self) -> u64 {
        self.open.as_ref().map_or(0, |(_, bytes)| bytes.get())
    }

    fn wire(&self) -> Result<proto::StagingRoot> {
        let encode = |root: &RootRef| {
            root.validate()?;
            Ok::<_, Anomaly>(root.encode())
        };
        Ok(proto::StagingRoot {
            directory: self.directory().map(encode).transpose()?,
            charged_bytes: Some(self.charged_bytes()),
            abandoned: self.abandoned().map(encode).transpose()?,
        })
    }

    fn from_wire(wire: proto::StagingRoot) -> Result<Self> {
        Self::new(
            wire.directory.as_deref().map(RootRef::decode).transpose()?,
            wire.charged_bytes.ok_or_else(invalid)?,
            wire.abandoned.as_deref().map(RootRef::decode).transpose()?,
        )
    }

    fn before_abandon(wire: proto::StagingRoot) -> Result<Self> {
        if wire.abandoned.is_some() { return Err(invalid()); }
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
    const ANCESTORS: &'static [Ancestor<Self>] = &[Ancestor {
        id: STAGING_BEFORE_ABANDON,
        decode_and_upgrade: |bytes| Self::before_abandon(proto::StagingRoot::decode(bytes).map_err(|_| invalid())?),
    }];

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
    const ANCESTORS: &'static [Ancestor<Self>] = &[Ancestor {
        id: STAGING_BEFORE_ABANDON,
        decode_and_upgrade: |bytes| Self::decode_with(bytes, StagingRoot::before_abandon),
    }];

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
        let part = StagingPartRef { root, digest: [5; 32], body_bytes: 19 };
        assert_eq!(StagingPartRef::decode(&original).unwrap(), part);
        assert_eq!(part.encode(), original);
    }

    #[test]
    fn a_staging_directory_survives_a_checkpoint_without_advancing_the_row_cut() {
        use crate::{catalog::roots::host_inventory, history::{DbHead, control_section}};

        let initial = DbHead::genesis([1; 16]);
        let directory = RootRef {
            address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
            digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
        };
        let held = StagingRoot::new(Some(directory.clone()), 2048, None).unwrap();
        let stage = StagingRootEdit { predecessor: StagingRoot::EMPTY, next: held.clone() };
        let head = initial.fold_control(&control_section(&stage), 7).unwrap();
        assert_eq!(head.head(), initial.head());
        let recovered = DbHead::restore(&head.snapshots().unwrap(), &host_inventory()).unwrap();
        assert_eq!(recovered.staging_root(), &held);
        assert!(recovered.fold_control(&control_section(&stage), 8).is_err());
        let retained = StagingRoot::new(None, 0, Some(directory)).unwrap();
        let abandon = StagingRootEdit { predecessor: held, next: retained.clone() };
        let head = recovered.fold_control(&control_section(&abandon), 8).unwrap();
        assert_eq!(head.staging_root().charged_bytes(), 0);
        assert_eq!(head.head(), initial.head());
        let recovered = DbHead::restore(&head.snapshots().unwrap(), &host_inventory()).unwrap();
        assert_eq!(recovered.staging_root(), &retained);
    }

    #[test]
    fn staging_reads_edits_and_snapshots_from_before_abandon_receipts() {
        let directory = RootRef {
            address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence: 3 },
            digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
        };
        let previous = StagingRoot::new(Some(directory.clone()), 2048, None).unwrap();
        let edit = StagingRootEdit { predecessor: previous.clone(), next: StagingRoot::EMPTY };
        let section = Framed::from_parts(StagingRoot::NAME.to_owned(), STAGING_BEFORE_ABANDON, previous.encode().unwrap());
        assert_eq!(section.decode::<StagingRoot>().unwrap(), previous);
        let section = Framed::from_parts(StagingRootEdit::NAME.to_owned(), STAGING_BEFORE_ABANDON, edit.encode().unwrap());
        assert_eq!(section.decode::<StagingRootEdit>().unwrap(), edit);

        let next = StagingRoot::new(None, 0, Some(directory)).unwrap();
        let edit = StagingRootEdit { next, ..edit };
        let section = Framed::from_parts(StagingRootEdit::NAME.to_owned(), STAGING_BEFORE_ABANDON, edit.encode().unwrap());
        assert!(section.decode::<StagingRootEdit>().is_err());
    }
}
