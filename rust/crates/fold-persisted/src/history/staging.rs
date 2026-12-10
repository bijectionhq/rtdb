//! The checkpointed pointer to open publications. Row staging and read cuts are independent of this register.

use std::num::NonZeroU64;

use prost::Message as _;
use rtdb_format::cow_page::RootRef;
use rtdb_value::{error::{Anomaly, Result}, hash::Digest, schema::{Schema, SchemaId}, timestamp::Timestamp};

use crate::{proto, schemas::{STAGING_ROOT_EDIT_ID, STAGING_ROOT_EDIT_NAME, STAGING_ROOT_ID, STAGING_ROOT_NAME}};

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
}

impl Schema for StagingRootEdit {
    const NAME: &'static str = STAGING_ROOT_EDIT_NAME;
    const ID: SchemaId = STAGING_ROOT_EDIT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::StagingRootEdit {
            predecessor: Some(self.predecessor.wire()?), next: Some(self.next.wire()?),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::StagingRootEdit::decode(bytes).map_err(|_| invalid())?;
        Ok(Self {
            predecessor: StagingRoot::from_wire(wire.predecessor.ok_or_else(invalid)?)?,
            next: StagingRoot::from_wire(wire.next.ok_or_else(invalid)?)?,
        })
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

    #[test]
    fn a_staging_directory_survives_a_checkpoint_without_advancing_the_row_cut() {
        use crate::{catalog::roots::host_inventory, history::{DbHead, control_section}};

        let initial = DbHead::genesis([1; 16]);
        let directory = RootRef {
            address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(2), sequence: 3 },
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
}
