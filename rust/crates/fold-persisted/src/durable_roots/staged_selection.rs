//! The selection that the birth root of a filtered fork keeps, sealed under the key of the child's birth record.
//!
//! A selection names tables, places and row ids, so it can tell of a row that an erase took. The birth root keeps its
//! ciphertext for the life of the child. The drop of the segment with the birth record destroys the key, and so nothing
//! else does it where that record was never written, or where an ended log lost its segment keys without its records being
//! read. Whoever settles an erase looks here.

#[path = "staged_selection_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod staged_selection_step;

use std::sync::Arc;

use bytes::Bytes;
use rtdb_frame_evidence::frame_header::FrameAddress;
use rtdb_keys::keyrings::UnitKeyrings;
use rtdb_record_payload::RecordKeys;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use uuid::Uuid;

use super::{ColdRoot, birth_object, root_evidence};
use staged_selection_step::{destroyed, punctured, selection};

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
        let image = fork.filtered.as_ref().map(|image| (image.owner.as_u128(), image.sealed_filter.len(), &image.sealed_filter));
        let Some((owner, sealed)) = selection(fork.parent.as_u128(), child.as_u128(), image) else { return Ok(None) };
        let owner = Uuid::from_u128(owner);
        let founder = rtdb_lineage::birth_records::lineage_of(store, owner).await?;
        Ok(Some(Self {
            keys: RecordKeys::new(Arc::clone(keyrings), rtdb_keys::names::LineageId(founder.into_bytes()), owner),
            address: fork.birth_address()?,
            sealed: sealed.clone(),
        }))
    }

    /// Whether the selection can still be opened. A key home that does not answer is an error and never a no.
    pub async fn opens(&self) -> Result<bool> {
        let reply = self.keys.open_staged_fork_filter(self.address, &self.sealed).await;
        root_evidence::staged_opening(reply.map_err(|error| destroyed(error, |cause| cause.code == rtdb_blob::error::UNIT_UNREADABLE)))
    }

    /// Destroys the key of the selection, which the birth record shares. Only for a child that no writer can open on its
    /// birth root any more: the first writer needs the selection to append that record.
    pub async fn destroy(&self) -> Result<()> {
        let reply = self.keys.puncture(self.address, &self.sealed).await;
        punctured(reply, |error| error.code == rtdb_blob::error::UNIT_UNREADABLE)
    }
}
