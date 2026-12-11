use std::{collections::BTreeSet, sync::Weak};

use rtdb_fold_persisted::head::HeadState;
use rtdb_format::log_record::shard::ShardId;
use rtdb_index::read_token::{AnswerHandle, AnswerReadToken, TokenPayload};
use rtdb_shard::{HeldCustody, HeldSet, ShardReads, ShardedCore, erase_certificate};
use rtdb_tx::transact::AnswerHolds;
use rtdb_typed::recorded_answer::RecordedAnswer;
use rtdb_unit_store::held_answers::HeldAnswers;
use rtdb_value::{coord::Version, error::{Kind, NotFoundKind, Result}};
use rtdb_writer::{WriterCore, WriterHandle};
use uuid::Uuid;

/// The owners and erase certificate of the very heads that answered a typed read.
#[derive(Debug)]
pub(crate) struct AnswerOwners {
    owners: BTreeSet<ShardId>,
    certificate: [u8; 32],
}

impl AnswerOwners {
    pub(crate) fn at<'a>(heads: impl Iterator<Item = (ShardId, &'a HeadState)> + Clone) -> Self {
        Self { owners: heads.clone().map(|(owner, _)| owner).collect(), certificate: erase_certificate(heads) }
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
        let writer = self.writer.upgrade().ok_or_else(AnswerReadToken::invalid)?;
        writer.capture_answer_custody(PlacedAnswers::capture).await
    }

    pub(super) async fn hold(&self, handle: AnswerHandle, body: Vec<u8>, owners: Option<&AnswerOwners>) -> Result<AnswerHandle> {
        let Some(owners) = owners else {
            self.home.put(handle, body).await?;
            return Ok(handle);
        };
        let placed = self.placed().await?;
        let at = Version(handle.position);
        let pin = placed.reads.pin_cut(&owners.owners, at).await.map_err(retired_as_invalid)?;
        pin.require_held().map_err(retired_as_invalid)?;
        if !pin.shards().eq(owners.owners.iter().copied())
            || erase_certificate(pin.parts().map(|part| (part.shard(), part.head()))) != owners.certificate
        {
            return Err(AnswerReadToken::invalid());
        }

        // Keep one canonical serialization, divided in shard order. The manifest authenticates each extent and its owner.
        let width = body.len().div_ceil(owners.owners.len());
        let mut bytes = body.into_iter();
        let parts = owners.owners.iter().map(|owner| (*owner, bytes.by_ref().take(width).collect())).collect();
        let handle = placed.custody.hold(handle.position, owners.certificate, parts).await?;
        pin.require_held().map_err(retired_as_invalid)?;
        if placed.certificate_at(at, &owners.owners).await? != owners.certificate {
            return Err(AnswerReadToken::invalid());
        }
        Ok(handle)
    }
}

#[async_trait::async_trait]
impl AnswerHolds for AnswerCustody {
    async fn redeem(&self, handle: AnswerHandle) -> Result<bytes::Bytes> {
        let body = self.home.get(handle).await?;
        if RecordedAnswer::is_held_body(&body) { return Ok(body); }
        let set = HeldSet::decode(handle, &body)?;
        let placed = self.placed().await?;
        let at = Version(set.position());
        let owners = set.owners().collect();
        let certificate = placed.certificate_at(at, &owners).await?;
        let parts = placed.custody.redeem(handle, certificate).await?;
        if placed.certificate_at(at, &owners).await? != certificate {
            return Err(AnswerReadToken::invalid());
        }
        Ok(parts.into_values().flatten().collect::<Vec<_>>().into())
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

    async fn certificate_at(&self, at: Version, owners: &BTreeSet<ShardId>) -> Result<[u8; 32]> {
        self.reads.require_not_retired(at).map_err(retired_as_invalid)?;
        let fresh = self.reads.fresh(owners, Some(at)).await.map_err(retired_as_invalid)?;
        if !fresh.heads.iter().map(|part| part.shard).eq(owners.iter().copied())
            || fresh.heads.iter().any(|part| part.head.check_not_undone(at.0).is_err())
        {
            return Err(AnswerReadToken::invalid());
        }
        self.reads.require_not_retired(at).map_err(retired_as_invalid)?;
        Ok(erase_certificate(fresh.heads.iter().map(|part| (part.shard, &part.head))))
    }
}

fn retired_as_invalid(error: rtdb_value::error::Anomaly) -> rtdb_value::error::Anomaly {
    if error.is(&Kind::NotFound(NotFoundKind::CutRetired)) { AnswerReadToken::invalid() } else { error }
}
