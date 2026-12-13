//! Base effects lent to the current ordering state for one serialized operation.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::EraseInflight;
use rtdb_fold_persisted::{head::HeadState, history::DbHead, ledger::erase_ledger::{AncestorMarks, ErasureReader, MaskingMarks}, meta::HeadLimits};
use logkeeper_contract::Lsn;
use rtdb_log::{DatabaseLog, restorable_floor::{RestorableFloor, RetainedHistory}};
use rtdb_tx::{floor::FloorClamp, request::RequestKind, transact::{GuardedWrite, Receipt}};
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};
use uuid::Uuid;

use super::WriterCore;

impl WriterCore {

    pub(super) async fn ordered_exact(&mut self, receipt: Receipt) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        let frame = self.write_view().adapter_exact_seal(&receipt).await?;
        Ok((receipt, frame))
    }
}

#[async_trait]
impl crate::runtime::ExactStream for WriterCore {

    async fn aligned_exact(&self, receipt: &Receipt) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        self.write_view().adapter_exact_seal(receipt).await
    }
}
