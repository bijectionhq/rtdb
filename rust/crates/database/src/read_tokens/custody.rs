use std::{collections::BTreeSet, sync::Weak};

use rtdb_format::log_record::shard::ShardId;
use rtdb_index::read_token::{AnswerHandle, AnswerReadToken, TokenPayload};
use rtdb_shard::{HeldCustody, ShardReads, ShardedCore};
use rtdb_tx::transact::AnswerHolds;
use rtdb_typed::recorded_answer::{AnswerErasure, RecordedAnswer};
use rtdb_unit_store::held_answers::{HeldAnswers, HeldManifest};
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
    /// The follower registration of a certified reader (`DatabaseHandle::follow`), which runs no shard runtime: it redeems a
    /// placed set over the followed database's owner heads. Empty on a writer.
    pub(super) follower: Weak<()>,
}

impl AnswerCustody {
    async fn placed(&self) -> Result<PlacedAnswers> {
        let writer = self.writer.upgrade().ok_or_else(AnswerReadToken::invalid)?;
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
        if let Some(owner) = self.follower.upgrade() {
            return self.redeem_followed(handle, &body, &owner).await;
        }
        let placed = self.placed().await?;
        let (manifest, record) = placed.custody.redeem(handle).await?;
        // The dependency-scoped certificate (SHARD-v2 R52): the record's own admitted units and versions, judged against every
        // owner's committed masks now. An erase elsewhere in the database leaves the answer redeemable.
        placed.check_erasure_at(Version(manifest.position()), &RecordedAnswer::recorded_erasure(&record)?.1).await?;
        Ok(record.into())
    }
}

impl AnswerCustody {
    /// Redeems a placed set at a certified reader that runs no shard runtime (ix-placeset SHARD handoff): the record is joined from
    /// the shared store, each part where its manifest names it, and judged against the head of every owner the reader follows,
    /// under its own dependencies and the authoritative floor (`rtdb_shard::judge_held_record`), as the reader judges any read.
    async fn redeem_followed(&self, handle: AnswerHandle, body: &[u8], owner: &std::sync::Arc<()>) -> Result<bytes::Bytes> {
        use rtdb_shard::WriterShards as _;
        let writer = self.writer.upgrade().ok_or_else(AnswerReadToken::invalid)?;
        let manifest = HeldManifest::decode(handle, body)?;
        let record = self.home.join(&manifest).await?;
        let (heads, _) = writer.follower_shard_heads(owner).await?;
        rtdb_shard::judge_held_record(&manifest, &record, heads.iter().map(|(_, head, _)| head))?;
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
