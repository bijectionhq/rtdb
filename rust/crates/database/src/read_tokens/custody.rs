use std::{collections::BTreeSet, sync::Weak};

use rtdb_format::log_record::shard::ShardId;
use rtdb_index::read_token::{AnswerHandle, AnswerReadToken, TokenPayload};
use rtdb_shard::{HeldCustody, ShardReads, ShardedCore};
use rtdb_tx::transact::AnswerHolds;
use rtdb_typed::recorded_answer::{AnswerErasure, RecordedAnswer};
use rtdb_unit_store::held_answers::HeldAnswers;
use rtdb_value::{coord::Version, error::{Kind, NotFoundKind, Result}};
use rtdb_writer::{WriterCore, WriterHandle};
use uuid::Uuid;

/// The owners whose heads answered a typed read: the owners a placed answer's record is divided across.
#[derive(Debug)]
pub(crate) struct AnswerOwners {
    owners: BTreeSet<ShardId>,
}

impl AnswerOwners {
    pub(crate) fn at(owners: impl Iterator<Item = ShardId>) -> Self {
        Self { owners: owners.collect() }
    }
}

/// Passive custody access shared by reads, guard admission and Changes.
#[derive(Clone)]
pub(super) struct AnswerCustody {
    pub(super) home: HeldAnswers,
    pub(super) writer: Weak<WriterHandle>,
}

impl AnswerCustody {
    async fn placed(&self) -> Result<PlacedAnswers> {
        let Some(writer) = self.writer.upgrade() else {
            return Err(AnswerReadToken::invalid());
        };
        writer.capture_answer_custody(PlacedAnswers::capture).await
    }

    pub(super) async fn hold(
        &self, handle: AnswerHandle, body: Vec<u8>, erasure: &AnswerErasure, owners: Option<&AnswerOwners>,
    ) -> Result<AnswerHandle> {
        let Some(owners) = owners else {
            self.home.put(handle, body).await?;
            return Ok(handle);
        };
        let placed = self.placed().await?;
        let at = Version(handle.position);
        let pin = placed.reads.pin_cut(&owners.owners, at).await.map_err(retired_as_invalid)?;
        pin.require_held().map_err(retired_as_invalid)?;
        if !pin.shards().eq(owners.owners.iter().copied()) {
            return Err(AnswerReadToken::invalid());
        }
        for part in pin.parts() {
            part.head().check_answer_erasure(erasure)?;
        }

        // Keep one canonical serialization, divided in shard order. The manifest authenticates each extent and its owner.
        let width = body.len().div_ceil(owners.owners.len());
        let mut bytes = body.into_iter();
        let parts = owners.owners.iter().map(|owner| (*owner, bytes.by_ref().take(width).collect())).collect();
        let handle = placed.custody.hold(handle.position, parts).await?;
        pin.require_held().map_err(retired_as_invalid)?;
        placed.check_erasure_at(at, erasure).await?;
        Ok(handle)
    }
}

#[async_trait::async_trait]
impl AnswerHolds for AnswerCustody {
    async fn redeem(&self, handle: AnswerHandle) -> Result<bytes::Bytes> {
        let body = self.home.get(handle).await?;
        if RecordedAnswer::is_recorded_body(&body) { return Ok(body); }
        let placed = self.placed().await?;
        let (manifest, record) = placed.custody.redeem(handle).await?;
        // The dependency-scoped certificate (SHARD-v2 R52): the record's own admitted units and versions, judged against every
        // owner's committed masks now. An erase elsewhere in the database leaves the answer redeemable.
        placed.check_erasure_at(Version(manifest.position()), &RecordedAnswer::recorded_erasure(&record)?.1).await?;
        Ok(record.into())
    }
}

struct PlacedAnswers {
    reads: ShardReads,
    custody: HeldCustody,
}

impl PlacedAnswers {
    fn capture(core: &WriterCore) -> Result<Self> {
        let shards = core.sharded().ok_or_else(AnswerReadToken::invalid)?;
        Ok(Self { reads: shards.reads(), custody: shards.held_custody(Uuid::from_bytes(core.database_id())) })
    }

    /// Checks `erasure`, a held record's admitted dependencies, against the committed masks of every current owner at a fresh
    /// read, with inherited closures before exact resolutions (`HeadState::check_answer_erasure`). Every current owner, not only
    /// the ones the record was divided across: a unit an owner held at the cut may since have moved, or its owner been retired
    /// into another, and an erase reaches it where it lies now. Invalid where the cut is no longer retained or was undone.
    async fn check_erasure_at(&self, at: Version, erasure: &AnswerErasure) -> Result<()> {
        self.reads.require_not_retired(at).map_err(retired_as_invalid)?;
        let fresh = self.reads.fresh(&self.reads.every_shard(), Some(at)).await.map_err(retired_as_invalid)?;
        for part in &fresh.heads {
            part.head.check_not_undone(at.0).map_err(|_| AnswerReadToken::invalid())?;
            part.head.check_answer_erasure(erasure)?;
        }
        self.reads.require_not_retired(at).map_err(retired_as_invalid)
    }
}

fn retired_as_invalid(error: rtdb_value::error::Anomaly) -> rtdb_value::error::Anomaly {
    if error.is(&Kind::NotFound(NotFoundKind::CutRetired)) { AnswerReadToken::invalid() } else { error }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::Arc};

    use rtdb_unit_store::held_answers::{HeldManifest, HeldPart};

    use super::*;

    #[tokio::test]
    async fn placed_manifest_without_writer_custody_is_an_invalid_read_witness() {
        let database = Uuid::from_u128(1);
        let owner = Uuid::from_u128(2);
        let store = Arc::new(rtdb_unit_store::memory::units());
        let extent = HeldManifest::frame_part(b"extent");
        let part = AnswerHandle::from_body(4, &extent);
        HeldAnswers::new(Arc::clone(&store), owner).put(part, extent).await.unwrap();
        let manifest = HeldManifest::new(4, BTreeMap::from([(1, HeldPart { database: owner, handle: part })])).unwrap();
        let handle = manifest.address();
        let home = HeldAnswers::new(store, database);
        home.put(handle, manifest.body()).await.unwrap();

        let custody = AnswerCustody { home, writer: Weak::new() };
        assert_eq!(custody.redeem(handle).await.unwrap_err().code, AnswerReadToken::invalid().code);
    }
}
