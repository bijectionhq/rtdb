//! The selection that the birth root of a filtered fork keeps, sealed under the key of the child's birth record.
//!
//! A selection names tables, places and row ids, so it can tell of a row that an erase took. The birth root keeps its
//! ciphertext for the life of the child. The drop of the segment with the birth record destroys the key, and so nothing
//! else does it where that record was never written, or where an ended log lost its segment keys without its records being
//! read. Whoever settles an erase looks here.

use std::sync::Arc;

use bytes::Bytes;
use rtdb_history::frame_header::FrameAddress;
use rtdb_unit_store::{keyrings::UnitKeyrings, record_payload::RecordKeys, unit_store::UnitStore};
use rtdb_value::error::Result;
use uuid::Uuid;

use super::{ColdRoot, birth_object};

pub struct StagedSelection {
    pub keys: RecordKeys,
    pub address: FrameAddress,
    pub sealed: Bytes,
}

impl StagedSelection {
    /// The selection that the birth root of `child` keeps. `None` for a child born whole, one whose birth root is gone, and
    /// the successor of a lost database, whose root keeps no selection.
    pub async fn of(store: &UnitStore, keyrings: &Arc<UnitKeyrings>, child: Uuid) -> Result<Option<Self>> {
        let Some(birth) = birth_object(store, child).await? else { return Ok(None) };
        let ColdRoot::Fork(fork) = birth.decode()? else { return Ok(None) };
        let Some(image) = fork.filtered_child(fork.parent, child).filter(|image| !image.sealed_filter.is_empty()) else {
            return Ok(None);
        };
        let founder = rtdb_lineage::lineage_secrets::lineage_of(store, child).await?;
        Ok(Some(Self {
            keys: RecordKeys::new(Arc::clone(keyrings), rtdb_keys::names::LineageId(founder.into_bytes()), child),
            address: fork.birth_address()?,
            sealed: image.sealed_filter.clone(),
        }))
    }

    /// Whether the selection can still be opened. A key home that does not answer is an error and never a no.
    pub async fn opens(&self) -> Result<bool> {
        match self.keys.open_staged_fork_filter(self.address, &self.sealed).await {
            Ok(opening) => Ok(opening.is_some()),
            // The whole keyring was destroyed before.
            Err(error) if error.code == rtdb_blob::error::UNIT_UNREADABLE => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Destroys the key of the selection, which the birth record shares. Only for a child that no writer can open on its
    /// birth root any more: the first writer needs the selection to append that record.
    pub async fn destroy(&self) -> Result<()> {
        match self.keys.puncture(self.address, &self.sealed).await {
            Err(error) if error.code == rtdb_blob::error::UNIT_UNREADABLE => Ok(()),
            outcome => outcome,
        }
    }
}
