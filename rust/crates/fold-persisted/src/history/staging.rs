//! The checkpointed pointer to open publications. Row staging and read cuts are independent of this register.

use std::num::NonZeroU64;

use prost::Message as _;
use rtdb_format::cow_page::RootRef;
use rtdb_value::{error::{Anomaly, Result}, schema::{Schema, SchemaId}};

use crate::{proto, schemas::{STAGING_ROOT_EDIT_ID, STAGING_ROOT_EDIT_NAME, STAGING_ROOT_ID, STAGING_ROOT_NAME}};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum StagingRoot {
    #[default]
    Empty,
    Held { directory: RootRef, charged_bytes: NonZeroU64 },
}

impl StagingRoot {
    pub fn charged_bytes(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::Held { charged_bytes, .. } => charged_bytes.get(),
        }
    }

    fn wire(&self) -> Result<proto::StagingRoot> {
        Ok(match self {
            Self::Empty => proto::StagingRoot { directory: None, charged_bytes: Some(0) },
            Self::Held { directory, charged_bytes } => {
                directory.validate()?;
                proto::StagingRoot { directory: Some(directory.encode()), charged_bytes: Some(charged_bytes.get()) }
            }
        })
    }

    fn from_wire(wire: proto::StagingRoot) -> Result<Self> {
        let charge = wire.charged_bytes.ok_or_else(invalid)?;
        match (wire.directory, NonZeroU64::new(charge)) {
            (None, None) => Ok(Self::Empty),
            (Some(directory), Some(charged_bytes)) => Ok(Self::Held { directory: RootRef::decode(&directory)?, charged_bytes }),
            _ => Err(invalid()),
        }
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
        let held = StagingRoot::Held {
            directory: RootRef {
                address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(2), sequence: 3 },
                digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
            },
            charged_bytes: NonZeroU64::new(2048).unwrap(),
        };
        let stage = StagingRootEdit { predecessor: StagingRoot::Empty, next: held.clone() };
        let head = initial.fold_control(&control_section(&stage), 7).unwrap();
        assert_eq!(head.head(), initial.head());
        let recovered = DbHead::restore(&head.snapshots().unwrap(), &host_inventory()).unwrap();
        assert_eq!(recovered.staging_root(), &held);
        assert!(recovered.fold_control(&control_section(&stage), 8).is_err());
        let abandon = StagingRootEdit { predecessor: held, next: StagingRoot::Empty };
        let head = recovered.fold_control(&control_section(&abandon), 8).unwrap();
        assert_eq!(head.staging_root().charged_bytes(), 0);
        assert_eq!(head.head(), initial.head());
    }
}
