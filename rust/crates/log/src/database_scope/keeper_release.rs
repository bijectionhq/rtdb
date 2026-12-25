//! Asks the keepers of a segment's own pool to give up its bytes, once the segment's key is destroyed.
//!
//! The key goes first, in both regions, and that deletion may come from any pool of the domain. Only a node of the
//! segment's pool then asks the keepers, and only through Logkeeper's one admitted hand, `Maintenance::release`
//! (`law::release_admission`: the caller's own pool and a key retired in both buckets). Each keeper reads for itself
//! that both copies of the key are retired before it drops a record, and only its own signed answer says that the bytes
//! are gone. A successful `drop_segment` says nothing about them: from another pool it sends the keepers nothing.
//!
//! RTDB sends one request to a keeper itself: [`OwnKeepers::ask_empty`], which asks whether a segment whose key may still
//! live is stored anywhere. `Maintenance::release` sends nothing for such a segment. The request is `Absence`, a read: the
//! keeper changes nothing to answer it (`law::absence_answer`). Lean `System.LogCalls.Call.askEmpty`.

use std::{future::Future, sync::Arc, time::Duration};

use futures::future::{Either, join_all, select};
use logkeeper::KeeperPort;
use logkeeper_contract::{
    D_SEG, DbRef, EndCause, Head, EvidenceVerifier, MAX_WITNESS_STEP, Member, Predecessor, ReadResult, Refusal, ReleaseAnswer,
    RootBasis, SegmentGenesis, SegmentHeader, SegmentId, SegmentRef, SignedDrop, effects::Monotonic,
};
use logkeeper_proto::{SegReply, SegRequest};

use super::{DatabaseLog, PoolLog, RegionalSegmentDrop, release_step};
use crate::unread::accounting::{Owes, owes};

/// How long one request to one keeper may take in a release pass. A release appends nothing, so Logkeeper's bound on
/// `LogConfig::call_timeout` does not limit it.
pub const RELEASE_CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// Requests one member can be sent in one release pass, one after the other: Logkeeper's release fences a member that
/// has not seen the segment fenced, then drops it again. One whose store is recorded as destroyed is then asked once more.
pub const RELEASE_CALLS_PER_MEMBER: u32 = 4;

/// A segment and the keepers that its genesis chose, which is all that asking them to drop it takes. A checked successor
/// names both, so a segment whose genesis no keeper describes any more can still be asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentKeepers {
    pub db: DbRef,
    pub segment: SegmentId,
    pub members: Vec<Member>,
    /// A time, in Unix milliseconds, by which the segment's genesis was issued. A store that says it never held the segment
    /// counts only once no genesis that old can still reach it.
    pub issued_by_ms: u64,
}

impl SegmentKeepers {
    /// Whether both name the same segment with the same keepers. What named them can bound the issue time differently.
    pub fn names_the_same(&self, other: &Self) -> bool {
        release_step::same_duty(self.db == other.db, self.segment == other.segment, self.members == other.members)
    }
}

impl From<&SegmentRef> for SegmentKeepers {
    fn from(segment: &SegmentRef) -> Self {
        Self { db: segment.db().clone(), segment: segment.id, members: segment.members().to_vec(), issued_by_ms: segment.genesis.issued_ms() }
    }
}

/// When the genesis that `header` was taken from was issued.
pub(crate) fn header_issued_ms(header: &SegmentHeader) -> u64 { (header.nonce >> 64) as u64 }

/// A time by which the genesis that `successor` continues was issued, when only its successor names it. The two come from
/// two nodes' clocks. Keepers take a genesis at most `MAX_WITNESS_STEP` ahead of their own clock and less than `D_SEG` behind
/// it. The second step covers how far the clocks of two keepers can lie apart.
pub(crate) fn predecessor_issued_by_ms(successor: &SegmentGenesis) -> u64 {
    let margin = D_SEG.saturating_add(MAX_WITNESS_STEP.saturating_mul(2));
    successor.issued_ms().saturating_add(u64::try_from(margin.as_millis()).unwrap_or(u64::MAX))
}

/// Shows that one genesis member stores nothing of one segment. Only [`DatabaseLog::release_members`] makes one, from
/// what the member answers in this pass. It stays true: a store that dropped the segment takes it never again, and one that never held it
/// signs that only once no genesis of it can still arrive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberReleased {
    member: Member,
    stated: bool,
}

impl MemberReleased {
    pub fn member(&self) -> &Member { &self.member }

    /// The member was silent, and the operator's record that its store is destroyed stands for its answer.
    pub fn store_destroyed(&self) -> bool { self.stated }
}

/// A member that did not say itself that it stores nothing of a segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Owing {
    pub(crate) member: Member,
    /// Its own store gave another answer, so that store exists and may hold the segment.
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

/// The keepers of a node's own pool. The handle is private and has one method, so RTDB can send them nothing else.
#[derive(Clone)]
pub(super) struct OwnKeepers(Arc<dyn KeeperPort>);

impl OwnKeepers {
    /// Asks `member` whether it stores nothing of `segment`. A store that does signs the answer. One that still holds the
    /// segment refuses with `Holds`, whatever became of the segment's key, and keeps its records.
    async fn ask_empty(&self, monotonic: &dyn Monotonic, member: &Member, segment: SegmentId) -> Option<SegReply> {
        match select(
            self.0.call_member(member, SegRequest::Absence { segment }), monotonic.sleep(RELEASE_CALL_TIMEOUT),
        ).await {
            Either::Left((reply, _)) => reply.ok(),
            Either::Right(_) => None,
        }
    }
}

/// The one place that decides whether a member's answer to `Absence` says that it stores nothing of the segment: the signed
/// statement of the exact store that the genesis named, which leaves only once no file of that store holds a record of the
/// segment. A store that replaced it under the same keeper says nothing about it. Silence and every refusal leave the
/// member owing: `Holds` of a keeper that has the segment, and `Erasing` of one that dropped it and still has its records
/// in a file.
/// Fresh evidence, however old the segment is: a signed drop settles a duty and is always asked for.
fn gave_up(
    answer: Option<&SegReply>, member: &Member, segment: SegmentId, issued_by_ms: u64, verifier: &dyn EvidenceVerifier,
) -> bool {
    matches!(answer, Some(SegReply::Dropped(signed)) if signed.settles(member, segment, issued_by_ms, verifier.now()))
}

/// The same judgement over the signed drops that a `Maintenance::release` answered: a member is released only by a
/// signed drop of its own store.
/// Fresh evidence, as in [`gave_up`].
fn released_by(dropped: &[SignedDrop], member: &Member, segment: SegmentId, issued_by_ms: u64, verifier: &dyn EvidenceVerifier) -> bool {
    dropped.iter().any(|signed| signed.settles(member, segment, issued_by_ms, verifier.now()))
}

/// Judges the members of `recorded`, whose stores an operator recorded as destroyed, once each was asked. `owing` holds those
/// that did not sign that they store nothing. A member that gave any other answer has a store, whatever the record says.
fn released_on_record(recorded: Vec<Member>, owing: &[Owing]) -> Vec<MemberReleased> {
    recorded.into_iter().filter_map(|member| match owing.iter().find(|owing| owing.member == member) {
        None => Some(MemberReleased { member, stated: false }),
        Some(owing) => match owes(owing.answered, Some(())) {
            Owes::Destroyed(()) => Some(MemberReleased { member, stated: true }),
            Owes::Answering | Owes::Silent => None,
        },
    }).collect()
}

/// Whether `answer` can come from the exact store of `member`. A signed answer names its store: one that replaced the
/// member's says that the member's is gone from that keeper, so an operator's record of its destruction still counts.
fn answered(answer: Option<&SegReply>, member: &Member) -> bool {
    release_step::answered(match answer {
        None => release_step::Reply::Silent,
        Some(SegReply::Dropped(signed)) => release_step::Reply::Signed { same_store: signed.store == member.store },
        Some(_) => release_step::Reply::Other,
    })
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
        &self, db: &DbRef, segment: SegmentId, members: &[Member], issued_by_ms: u64,
    ) -> ReadResult<Vec<Owing>> {
        let Some(keepers) = self.own_keepers.as_ref().filter(|_| db.same_database(&self.db) && db.pool == self.db.pool) else {
            return Err(Refusal::NotInScope);
        };
        let (monotonic, verifier) = (self.monotonic.as_ref(), self.verifier.as_ref());
        let answers = join_all(members.iter().map(|member| async move {
            let reply = keepers.ask_empty(monotonic, member, segment).await;
            let empty = gave_up(reply.as_ref(), member, segment, issued_by_ms, verifier);
            (!empty).then(|| Owing { member: member.clone(), answered: answered(reply.as_ref(), member) })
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
    /// above the checkpoint its End names. Whatever cannot be read counts as a live segment,
    /// and a register without a head refuses: a database that left the pool had one.
    pub async fn keeps_segments_in_this_pool(&self) -> ReadResult<bool> {
        self.require_public_head()?;
        let head = self.head().await?;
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
            match release_step::seen(self.segment_key_state(db, id).await.is_tombstoned(), db.pool == self.db.pool) {
                release_step::Seen::AllGone => return Ok(false),
                release_step::Seen::Kept => return Ok(true),
                release_step::Seen::Older => {}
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
    /// [`Self::hand_over_installed`]. A segment that is in neither this answer nor the collection ledger never held
    /// a record. Empty on a handle without the head registers, which installs through none.
    pub async fn installed_keepers(&self) -> ReadResult<Vec<SegmentKeepers>> {
        match &self.scoped_heads {
            Some(heads) => heads.installed_keepers(&self.db).await,
            None => Ok(Vec::new()),
        }
    }

    /// Hands the recorded keepers of `only`, or of every recorded segment, to the collection ledger. `owe` stores the row
    /// that asks one segment's keepers to drop it. The log forgets an entry only after `owe` stored its row.
    pub async fn hand_over_installed<F>(
        &self, only: Option<SegmentId>, owe: impl Fn(SegmentKeepers) -> F,
    ) -> rtdb_value::error::Result<()>
    where
        F: Future<Output = rtdb_value::error::Result<()>>,
    {
        match &self.scoped_heads {
            Some(heads) => heads.hand_over_installed(&self.db, only, owe).await,
            None => Ok(()),
        }
    }

    /// Asks each member of `kept` in `owed` once, through Logkeeper's `Maintenance::release`, to drop the segment, and
    /// answers those whose own store signed that it holds nothing of it. `recorded` holds the members whose stores an operator
    /// recorded as destroyed. A release does not say whether a member that signed nothing answered at all, so each of them is
    /// asked again, and its record counts only if it is silent. `erased` shows that the segment's key is
    /// tombstoned in both regions, so nothing readable is lost. `NotInScope` when the segment belongs to another pool,
    /// whose nodes ask instead. A release Logkeeper does not admit (its own read of the key is not yet retired in both
    /// buckets) sent nothing and releases nobody.
    pub async fn release_members(
        &self, erased: &RegionalSegmentDrop, kept: &SegmentKeepers, owed: &[Member], recorded: &[Member],
    ) -> ReadResult<Vec<MemberReleased>> {
        let same_segment = kept.db.same_database(&self.db) && erased.segment == kept.segment
            && erased.db.same_database(&self.db);
        let members = owed.iter().all(|member| kept.members.contains(member));
        match release_step::may_ask(same_segment, members, self.owns_keepers_of(kept)) {
            release_step::Ask::Asks => {}
            release_step::Ask::Mismatch => return Err(Refusal::InvalidBasis),
            release_step::Ask::OtherPool => return Err(Refusal::NotInScope),
        }
        let dropped = match self.maintenance.release(&kept.db, kept.segment, owed).await? {
            ReleaseAnswer::NotAdmitted => return Ok(Vec::new()),
            ReleaseAnswer::Asked { dropped } => dropped,
        };
        let verifier = self.verifier.as_ref();
        let (signed, rest): (Vec<_>, Vec<_>) = owed.iter().cloned()
            .partition(|member| released_by(&dropped, member, kept.segment, kept.issued_by_ms, verifier));
        let mut released: Vec<_> = signed.into_iter().map(|member| MemberReleased { member, stated: false }).collect();
        let recorded: Vec<_> = rest.into_iter().filter(|member| recorded.contains(member)).collect();
        if !recorded.is_empty() {
            let owing = self.members_not_empty(&kept.db, kept.segment, &recorded, kept.issued_by_ms).await?;
            released.extend(released_on_record(recorded, &owing));
        }
        Ok(released)
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{ClockBounds, DropState, KeeperId, SignedDrop, StoreIncarnation, Zone};
    use logkeeper_proto::SegRefusal;

    use super::*;

    #[test]
    fn a_record_of_a_destroyed_store_stands_only_for_a_silent_member() {
        let member = |id| Member { keeper: KeeperId(id), zone: Zone::new("z1").unwrap(), store: StoreIncarnation(id) };
        let owing = [Owing { member: member(1), answered: true }, Owing { member: member(2), answered: false }];
        let released = released_on_record(vec![member(1), member(2), member(3)], &owing);
        let shown: Vec<_> = released.iter().map(|gone| (gone.member().clone(), gone.store_destroyed())).collect();
        assert_eq!(shown, [(member(2), true), (member(3), false)], "the first has a store, and the last one signed");
    }

    #[test]
    fn a_member_is_released_only_by_its_own_stores_signed_answer_that_nothing_is_left() {
        let identities = logkeeper_testkit::TestIdentities::new();
        let (segment, issued_ms) = (SegmentId(9), 1_000);
        let member = |id| Member { keeper: KeeperId(id), zone: Zone::new("z1").unwrap(), store: StoreIncarnation(id) };
        let at_us = |ms: u64| i64::try_from(ms * 1_000).unwrap();
        let life_ms = u64::try_from(D_SEG.as_millis()).unwrap();
        let signed = |keeper: u128, store: u128, of: u128, state, ms| {
            let signer = identities.issue(KeeperId(keeper), Zone::new("z1").unwrap());
            SegReply::Dropped(SignedDrop::sign(
                &signer, StoreIncarnation(store), SegmentId(of), state, at_us(ms), ClockBounds::DEFAULT,
            ).unwrap())
        };
        let judged = |answer: Option<SegReply>| gave_up(answer.as_ref(), &member(1), segment, issued_ms, &identities);
        assert!(judged(Some(signed(1, 1, 9, DropState::Dropped, issued_ms))));
        assert!(judged(Some(signed(1, 1, 9, DropState::Absent, issued_ms + life_ms))));
        assert!(!judged(Some(signed(1, 1, 9, DropState::Absent, issued_ms + life_ms - 1))), "its genesis can still arrive");
        assert!(!judged(Some(signed(1, 2, 9, DropState::Dropped, issued_ms))), "a store that replaced the member's");
        assert!(!judged(Some(signed(2, 1, 9, DropState::Dropped, issued_ms))), "another keeper");
        assert!(!judged(Some(signed(1, 1, 8, DropState::Dropped, issued_ms))), "another segment");
        for owing in [
            SegRefusal::KeyNotRetired, SegRefusal::Erasing, SegRefusal::NotFenced, SegRefusal::NotInScope, SegRefusal::NotFound,
            SegRefusal::Holds,
        ] {
            assert!(!judged(Some(SegReply::Refused(owing))));
        }
        assert!(!judged(None), "silence is no answer");
        assert!(answered(Some(&signed(1, 1, 9, DropState::Absent, issued_ms)), &member(1)));
        assert!(!answered(Some(&signed(1, 2, 9, DropState::Absent, issued_ms)), &member(1)), "a store that replaced the member's");
        assert!(!answered(None, &member(1)));
    }
}
