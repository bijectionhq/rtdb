//! Asks the keepers of a segment's own pool to give up its bytes, once the segment's key is destroyed.
//!
//! The key goes first, in both regions, and that deletion may come from any pool of the domain. Only a node of the
//! segment's pool then asks the keepers, and only a member's own answer says that its bytes are gone. A successful
//! `drop_segment` says nothing about them: from another pool it sends the keepers nothing.

use std::{sync::Arc, time::Duration};

use futures::future::{Either, join_all, select};
use logkeeper::KeeperPort;
use logkeeper_contract::{
    Checkpoint, DROPPED_NONCE, DbRef, EndCause, Head, IdentityVerifier, Member, Predecessor, ReadResult, Refusal, RootBasis,
    SegmentHeader, SegmentId, SegmentRef, SignedPosition, effects::Monotonic,
};
use logkeeper_proto::{SegRefusal, SegReply, SegRequest};

use super::{DatabaseLog, PoolLog, RegionalSegmentDrop};
use crate::keeper::MAX_CALL_TIMEOUT;

/// How long one request to one keeper may take in a release pass.
pub const RELEASE_CALL_TIMEOUT: Duration = MAX_CALL_TIMEOUT;

/// Requests one member can be sent in one release pass, one after the other: the first confirmation, the drop, a fence,
/// the drop again and the last confirmation.
pub const RELEASE_CALLS_PER_MEMBER: u32 = 5;

/// A genesis member's own answer that it stores nothing of one segment. Only [`DatabaseLog::release_members`] makes one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberReleased {
    member: Member,
}

impl MemberReleased {
    pub fn member(&self) -> &Member { &self.member }
}

/// One member's answer to the confirmation question.
enum Confirmation {
    /// It stores nothing of the segment. A member that dropped it also signs its last position.
    Released(Option<SignedPosition>),
    Unconfirmed,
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

    /// The one place that decides whether `member` stores nothing of `segment`. The request and the answers it accepts
    /// are Logkeeper's confirmation of a drop, and they change here only.
    async fn confirm(
        &self, monotonic: &dyn Monotonic, member: &Member, segment: &SegmentRef, verifier: &dyn IdentityVerifier,
    ) -> Confirmation {
        let request = SegRequest::Stamp { segment: segment.id, nonce: DROPPED_NONCE };
        match self.call(monotonic, member, request).await {
            Some(SegReply::State(state)) => match state.stamp {
                Some(position) if position.keeper == member.keeper && position.verifies_member(
                    segment.id, segment.members(), segment.genesis.base, segment.genesis.last_allowed,
                    Some(&DROPPED_NONCE), verifier,
                ) => Confirmation::Released(Some(position)),
                _ => Confirmation::Unconfirmed,
            },
            Some(SegReply::Refused(SegRefusal::NotFound)) => Confirmation::Released(None),
            _ => Confirmation::Unconfirmed,
        }
    }

    /// Sends the drop, and fences the segment first at a member that asks for it. The reply settles nothing: every
    /// refusal, that of a keeper that has not yet read both key tombstones included, leaves the member to a later pass.
    async fn drop_at(
        &self, monotonic: &dyn Monotonic, member: &Member, segment: &SegmentRef, coverage: &Checkpoint, dropped: &[SignedPosition],
    ) {
        let request = || SegRequest::Drop { segment: segment.id, coverage: Some(coverage.clone()), dropped: dropped.to_vec() };
        if let Some(SegReply::Refused(SegRefusal::NotFenced)) = self.call(monotonic, member, request()).await
            && let Some(SegReply::State(state)) =
                self.call(monotonic, member, SegRequest::Fence { segment: segment.id, holder: None }).await
            && state.is_fenced()
        {
            let _ = self.call(monotonic, member, request()).await;
        }
    }
}

impl PoolLog {
    /// Lets this handle ask the keepers of its own pool to release dropped segments. A handle of another pool gets none.
    pub fn with_own_keepers(mut self, port: Arc<dyn KeeperPort>) -> Self {
        self.own_keepers = Some(OwnKeepers(port));
        self
    }
}

impl DatabaseLog {
    /// Whether this node's pool is the one that must ask the keepers of `segment`.
    pub fn owns_keepers_of(&self, segment: &SegmentRef) -> bool {
        self.own_keepers.is_some() && segment.db().same_database(&self.db) && segment.db().pool == self.db.pool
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

    /// One round over the members of `segment` in `owed`: confirm, drop where that fails, and confirm again. It answers
    /// the members that hold nothing. `erased` shows that the segment's key is tombstoned in both regions, so the bytes a
    /// drop removes can never be read again and `coverage` needs no new admission. `NotInScope` when the segment belongs
    /// to another pool, whose nodes ask instead.
    pub async fn release_members(
        &self, erased: &RegionalSegmentDrop, segment: &SegmentRef, coverage: &Checkpoint, owed: &[Member],
    ) -> ReadResult<Vec<MemberReleased>> {
        if !segment.consistent() || !segment.db().same_database(&self.db)
            || erased.segment != segment.id || !erased.db.same_database(&self.db)
            || !coverage.db.same_database(&self.db)
        {
            return Err(Refusal::InvalidBasis);
        }
        let Some(keepers) = self.own_keepers.as_ref().filter(|_| self.owns_keepers_of(segment)) else {
            return Err(Refusal::NotInScope);
        };
        let (monotonic, verifier) = (self.monotonic.as_ref(), self.verifier.as_ref());
        // Every member is asked, not only those in `owed`: one with a tail above the coverage gives it up only on the
        // signed last positions of the others.
        let members = segment.members();
        let first = join_all(members.iter().map(|member| keepers.confirm(monotonic, member, segment, verifier))).await;
        let dropped: Vec<SignedPosition> = first.iter().filter_map(|answer| match answer {
            Confirmation::Released(position) => position.clone(),
            Confirmation::Unconfirmed => None,
        }).collect();
        let dropped = dropped.as_slice();
        let answers = join_all(members.iter().zip(&first).filter(|(member, _)| owed.contains(member)).map(|(member, first)| async move {
            let released = match first {
                Confirmation::Released(_) => true,
                Confirmation::Unconfirmed => {
                    keepers.drop_at(monotonic, member, segment, coverage, dropped).await;
                    matches!(keepers.confirm(monotonic, member, segment, verifier).await, Confirmation::Released(_))
                }
            };
            released.then(|| MemberReleased { member: member.clone() })
        })).await;
        Ok(answers.into_iter().flatten().collect())
    }
}
