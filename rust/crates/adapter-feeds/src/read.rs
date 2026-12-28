//! The committed family closure held by a read, issued only through a writer.
use std::sync::Arc;
use rtdb_domain::cut_selection;
#[cfg(feature = "writer")]
use rtdb_domain::region_answer::RegionServed;
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_value::error::{Anomaly, Result};
#[cfg(feature = "writer")]
use rtdb_writer::WriterHandle;
use crate::read_capture::{CapturedHead, UnopenedHead};

/// The current floor and durable erasure masks a captured read must use, independently of its replica's applied cut,
/// shared by writers, followers and views. Its floor check is [`cut_selection::cut_retired`].
pub struct ReadAdmission {
    floor: u64,
    masks: Arc<LineageErasures>,
}

impl ReadAdmission {
    #[cfg(feature = "writer")]
    pub async fn current(writer: &WriterHandle, floor: u64) -> Result<Self> {
        let (masks, _) = writer.read_masks().await?;
        Ok(Self { floor, masks })
    }

    #[cfg(feature = "writer")]
    pub async fn speculative(
        writer: &WriterHandle, generation: rtdb_storage_encoding::coord::SpeculativeGeneration,
        position: u64, epoch: Option<u64>, pool: Option<&str>,
    ) -> Result<(Self, RegionServed)> {
        let (floor, masks, region) = writer.speculative_read_admission(generation, epoch, pool).await?;
        let admission = Self { floor, masks };
        admission.require_cut(position)?;
        Ok((admission, region))
    }


    /// An admission of `floor` and the committed `masks`, as a test reads them.
    #[cfg(any(test, feature = "test-support"))]
    pub fn committed(floor: u64, masks: Arc<LineageErasures>) -> Self { Self { floor, masks } }

    /// The floor read from the live head register by `DatabaseHandle::admit_replica_read`.
    pub fn floor_in_force(&self) -> u64 { self.floor }

    pub fn require_cut(&self, position: u64) -> Result<()> {
        require_floor(self.floor, position)
    }

    /// The committed lineage mask this read admitted, including all ancestor ledgers in force.
    pub fn family_closure(&self) -> &Arc<LineageErasures> { &self.masks }

    /// Admits the owner's folded erases together with this read's committed family mask (SHARD-v2 R52).
    pub fn admit_owner(&self, head: &UnopenedHead) -> CapturedHead {
        head.opened_as_owner(&self.masks)
    }

    /// Opens the head for a read under the committed family closure.
    pub fn mask(&self, head: &UnopenedHead) -> CapturedHead {
        head.opened(self.family_closure())
    }

}

pub fn require_floor(floor: u64, position: u64) -> Result<()> {
    if cut_selection::cut_retired(floor, position) {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The read cut is below the floor in force")
            .with_context("position", position.into()).with_context("floor", floor.into()));
    }
    Ok(())
}

