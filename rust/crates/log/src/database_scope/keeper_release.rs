//! Asks the keepers of a segment's own pool to give up its bytes, once the segment's key is destroyed.
//!
//! The key goes first, in both regions, and that deletion may come from any pool of the domain. Only a node of the
//! segment's pool then asks the keepers. Each keeper reads for itself that both copies of the key are retired before it
//! drops a record, and only its own answer says that the bytes are gone. A successful `drop_segment` says nothing about
//! them: from another pool it sends the keepers nothing.

use std::{sync::Arc, time::Duration};

use futures::future::{Either, join_all, select};
use logkeeper::KeeperPort;
use logkeeper_contract::{
    DbRef, EndCause, Head, Member, Predecessor, ReadResult, Refusal, RootBasis, SegmentHeader, SegmentId, SegmentRef,
    effects::Monotonic,
};
use logkeeper_proto::{SegRefusal, SegReply, SegRequest};

use super::{DatabaseLog, PoolLog, RegionalSegmentDrop};
use crate::keeper::MAX_CALL_TIMEOUT;

/// How long one request to one keeper may take in a release pass.
pub const RELEASE_CALL_TIMEOUT: Duration = MAX_CALL_TIMEOUT;

/// Requests one member can be sent in one release pass, one after the other: the drop, a fence and the drop again.
pub const RELEASE_CALLS_PER_MEMBER: u32 = 3;

/// The nonce of the question whether a member stores anything of a segment. No signature is read from the answer.
const EMPTY_NONCE: [u8; 32] = [0; 32];

/// A segment and the keepers that its genesis chose, which is all that asking them to drop it takes. A checked successor
/// names both, so a segment whose genesis no keeper describes any more can still be asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentKeepers {
    pub db: DbRef,
    pub segment: SegmentId,
    pub members: Vec<Member>,
}

impl From<&SegmentRef> for SegmentKeepers {
    fn from(segment: &SegmentRef) -> Self {
        Self { db: segment.db().clone(), segment: segment.id, members: segment.members().to_vec() }
    }
}

/// A genesis member's own answer that it stores nothing of one segment. Only [`DatabaseLog::release_members`] makes one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberReleased {
    member: Member,
}

impl MemberReleased {
    pub fn member(&self) -> &Member { &self.member }
}

/// A member that did not say itself that it stores nothing of a segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Owing {
    pub(crate) member: Member,
    /// It gave another answer, so its store exists and may hold the segment.
    pub(crate) answered: bool,
}

/// One segment of a walk down from the head.
enum Link {
    Opened(SegmentRef),
    Named { db: DbRef, id: SegmentId, members: Vec<Member> },
}

impl Link {
    fn named(header: &SegmentHeader) -> Self {
        Self::Named { db: header.db.clone(), id: header.id(), members: header.members.clone() }
    }
}

/// The keepers of a node's own pool, for the requests that only that pool may send.
#[derive(Clone)]
pub(super) struct OwnKeepers(Arc<dyn KeeperPort>);

impl OwnKeepers {
    async fn call(&self, monotonic: &dyn Monotonic, member: &Member, request: SegRequest) -> Option<SegReply> {
        match select(self.0.call_member(member, request), monotonic.sleep(RELEASE_CALL_TIMEOUT)).await {
            Either::Left((reply, _)) => reply.ok(),
            Either::Right(_) => None,
        }
    }

    /// Whether `member` stores nothing of `segment`, after asking it to drop the segment. A member that has not seen the
    /// segment fenced asks for the fence first.
    async fn release(&self, monotonic: &dyn Monotonic, member: &Member, segment: SegmentId) -> bool {
        let dropped = self.call(monotonic, member, SegRequest::Drop { segment }).await;
        if !matches!(dropped, Some(SegReply::Refused(SegRefusal::NotFenced))) {
            return gave_up(dropped.as_ref());
        }
        match self.call(monotonic, member, SegRequest::Fence { segment, holder: None }).await {
            Some(SegReply::State(state)) if state.is_fenced() => {
                gave_up(self.call(monotonic, member, SegRequest::Drop { segment }).await.as_ref())
            }
            _ => false,
        }
    }
}

/// The one place that decides whether a member's answer to `Drop` says that it stores nothing of the segment: the state
/// of its tombstone, or that it knows no such segment. Silence and every other refusal, `KeyNotRetired` of a keeper that
/// has not read both retired copies of the key included, leave the member owing.
fn gave_up(answer: Option<&SegReply>) -> bool {
    matches!(answer, Some(SegReply::State(_) | SegReply::Refused(SegRefusal::NotFound)))
}

impl PoolLog {
    /// Lets this handle ask the keepers of its own pool to release dropped segments. A handle of another pool gets none.
    pub fn with_own_keepers(mut self, port: Arc<dyn KeeperPort>) -> Self {
        self.own_keepers = Some(OwnKeepers(port));
        self
    }
}

impl DatabaseLog {
    /// The members that did not say themselves that they store nothing of `segment`, whose genesis named `members`. Silence,
    /// a timeout and every other answer leave a member in the list. `NotInScope` when the segment belongs to another pool.
    pub(crate) async fn members_not_empty(
        &self, db: &DbRef, segment: SegmentId, members: &[Member],
    ) -> ReadResult<Vec<Owing>> {
        let Some(keepers) = self.own_keepers.as_ref().filter(|_| db.same_database(&self.db) && db.pool == self.db.pool) else {
            return Err(Refusal::NotInScope);
        };
        let monotonic = self.monotonic.as_ref();
        let answers = join_all(members.iter().map(|member| async move {
            let request = SegRequest::Stamp { segment, nonce: EMPTY_NONCE };
            match keepers.call(monotonic, member, request).await {
                Some(SegReply::Refused(SegRefusal::NotFound)) => None,
                reply => Some(Owing { member: member.clone(), answered: reply.is_some() }),
            }
        })).await;
        Ok(answers.into_iter().flatten().collect())
    }

    /// Whether this node's pool is the one that must ask the keepers of `kept`.
    pub fn owns_keepers_of(&self, kept: &SegmentKeepers) -> bool {
        self.own_keepers.is_some() && kept.db.same_database(&self.db) && kept.db.pool == self.db.pool
    }

    /// Whether a segment of this handle's pool still has a live key, for a database that now lives in another pool or was
    /// declared lost. The walk starts at the public head and stops at the first segment whose key is tombstoned in both
    /// regions, because drops go from the oldest segment up. A lost log's walk starts at the segment it lost, which lies
    /// above the checkpoint its End names. Whatever cannot be read counts as a live segment.
    pub async fn keeps_segments_in_this_pool(&self) -> ReadResult<bool> {
        self.require_public_head()?;
        let head = match self.head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Ok(false),
            Err(error) => return Err(error),
        };
        self.check_head(&head.value)?;
        if head.pool == self.db.pool && !matches!(&head.value, Head::End { .. }) {
            return Ok(true);
        }
        let mut at = match &head.value {
            Head::Hot { genesis, .. } => Link::Opened(SegmentRef::new(genesis.clone())),
            Head::End { cause: EndCause::Terminal { last: Some(last), .. }, .. } => Link::Opened(SegmentRef::new((**last).clone())),
            Head::End { cause: EndCause::Lost { .. }, .. } => match self.lost_segment(&head).await? {
                Some(lost) => Link::Opened(lost),
                None => return Ok(true),
            },
            Head::Cold(_) | Head::End { .. } => match head.value.checkpoint() {
                Some(checkpoint) if checkpoint.db.same_database(&self.db) => Link::named(checkpoint.genesis()),
                Some(_) => return Ok(false),
                None => return Ok(!matches!(&head.value,
                    Head::Cold(image) if matches!(&image.basis, RootBasis::Empty | RootBasis::Fork { .. }))),
            },
        };
        loop {
            let (db, id) = match &at {
                Link::Opened(segment) => (segment.db(), segment.id),
                Link::Named { db, id, .. } => (db, *id),
            };
            if self.segment_key_state(db, id).await.is_tombstoned() {
                return Ok(false);
            }
            if db.pool == self.db.pool {
                return Ok(true);
            }
            let segment = match at {
                Link::Opened(segment) => segment,
                Link::Named { db, id, members } => match self.segments.genesis(&db, id, &members).await {
                    Ok(segment) if segment.id == id => segment,
                    Ok(_) => return Err(Refusal::Corrupted),
                    Err(_) => return Ok(true),
                },
            };
            at = match &segment.genesis.predecessor {
                // A roll keeps its pool. Only a park, which leaves a checkpoint, comes before a move.
                Predecessor::Segment { id, members, .. } => {
                    Link::Named { db: segment.db().clone(), id: *id, members: members.clone() }
                }
                Predecessor::Checkpoint(checkpoint) if checkpoint.db.same_database(&self.db) => Link::named(checkpoint.genesis()),
                _ => return Ok(false),
            };
        }
    }

    /// The keepers of every segment that a head of this database installed or tried to install, until
    /// [`Self::forget_installed_keepers`]. A segment that is in neither this answer nor the collection ledger never held
    /// a record. Empty on a handle without the head registers, which installs through none.
    pub async fn installed_keepers(&self) -> ReadResult<Vec<SegmentKeepers>> {
        match &self.scoped_heads {
            Some(heads) => heads.installed_keepers(&self.db).await,
            None => Ok(Vec::new()),
        }
    }

    /// Forgets the keepers of `segments`, for which the collection ledger already holds a row.
    pub async fn forget_installed_keepers(&self, segments: &[SegmentId]) -> ReadResult<()> {
        match &self.scoped_heads {
            Some(heads) => heads.forget_installed_keepers(&self.db, segments).await,
            None => Ok(()),
        }
    }

    /// Asks each member of `kept` in `owed` once to drop the segment, and answers those that store nothing of it. `erased`
    /// shows that the segment's key is tombstoned in both regions, so nothing readable is lost. `NotInScope` when the
    /// segment belongs to another pool, whose nodes ask instead.
    pub async fn release_members(
        &self, erased: &RegionalSegmentDrop, kept: &SegmentKeepers, owed: &[Member],
    ) -> ReadResult<Vec<MemberReleased>> {
        if !kept.db.same_database(&self.db) || erased.segment != kept.segment || !erased.db.same_database(&self.db)
            || owed.iter().any(|member| !kept.members.contains(member))
        {
            return Err(Refusal::InvalidBasis);
        }
        let Some(keepers) = self.own_keepers.as_ref().filter(|_| self.owns_keepers_of(kept)) else {
            return Err(Refusal::NotInScope);
        };
        let monotonic = self.monotonic.as_ref();
        let answers = join_all(owed.iter().map(|member| async move {
            keepers.release(monotonic, member, kept.segment).await.then(|| MemberReleased { member: member.clone() })
        })).await;
        Ok(answers.into_iter().flatten().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_member_is_released_only_by_its_own_answer_that_nothing_is_left() {
        assert!(gave_up(Some(&SegReply::Refused(SegRefusal::NotFound))));
        for owing in [SegRefusal::KeyNotRetired, SegRefusal::NotFenced, SegRefusal::NotInScope] {
            assert!(!gave_up(Some(&SegReply::Refused(owing))));
        }
        assert!(!gave_up(None), "silence is no answer");
    }
}
