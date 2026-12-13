//! A fork family member's resolution of a family erase on a sharded database (SHARD-v2 R52, §5.1 K12).
//!
//! No record of home's stream resolves a family erase, and no shard waits for one before its batch or its flush (R52): every
//! owner's reads admit the committed family mask, its writes refuse the closed units through the family closure, and its
//! versions leave through the normal purge. A placed member, scoped from its first `Place`, resolves each family erase by its
//! derived erase ([`ShardWriter::derive_erase`]), a write-free scoped `Xact` inside the member. At N = 1 no shard writer
//! exists, and the unsharded writer resolves as before.

use crate::HeadPlacement as _;
use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::{request::FamilyResolution, transact::{Receipt, ResolvedTransact, TransactionRecord}};
use rtdb_value::{error::{Anomaly, Result}, coord::Version};

use crate::{FrameBatch, is_definite};
use super::ShardWriter;

impl ShardWriter {
    /// Resolves the family erase `resolution` names by this member's derived erase (SHARD-v2 §5.1 K12), coordinated by home, and
    /// answers its receipt; refused where the member was never placed, which is not scoped and resolves nothing (R52).
    pub async fn resolve_family(&mut self, resolution: &FamilyResolution) -> Result<Receipt> {
        self.derive_erase(resolution).await
    }

    pub(super) fn check_resolution_owner(&self) -> Result<()> {
        if self.shard != ShardId::HOME {
            return Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "Only home coordinates a member's derived erase"));
        }
        // SHARD-v2 R52, §5.1 K12: a placed member resolves a family erase only by its derived erase, once it scopes its
        // erases; before that its reads admit the committed family mask and its versions leave through the normal purge.
        if !self.head().meta.shard_placement().scopes_erasure() {
            return Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED,
                "A member never placed is not scoped and resolves no family erase"));
        }
        Ok(())
    }

    /// Releases the versions of a grant that wrote nothing, so home's gate does not wait on them. A release that does
    /// not land leaves the writer uncertain: its next request takes what home holds.
    pub(super) async fn release_granted(&mut self, versions: Vec<Version>) {
        self.pipeline.withdraw();
        let batch = FrameBatch { terms: Default::default(),
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, frames: Vec::new(), released: versions,
        };
        if let Err(error) = self.port.submit(batch).await {
            self.uncertain |= !is_definite(&error);
        }
    }

    /// Folds what `tx`, home's global record at `version`, does to the escrowed-bound blocks lying at this shard (SHARD-v2 R59): a
    /// definition that ends a bound deletes each of its blocks where the block's key names, so this shard deletes its own as it folds
    /// the definition, at the record's version, before any later version. Home applies its own record whole; a record at or below
    /// the head folded already.
    pub(super) async fn fold_bound_deletes(&mut self, tx: &ResolvedTransact, version: Version) -> Result<()> {
        let folded = self.pipeline.durable().cut().basis.position();
        if self.shard == ShardId::HOME || version.0 <= folded {
            return Ok(());
        }
        let Some(deletes) = tx.bound_deletes_at(self.pipeline.durable().head(), self.shard) else { return Ok(()) };
        self.pipeline.withdraw();
        self.pipeline.durable_mut().apply_prefetched(&self.buffers, version.0, TransactionRecord::Tx(deletes)).await?;
        self.pipeline.withdraw();
        Ok(())
    }
}
