//! Asks the keepers of a segment's own pool to give up its bytes, once the segment's key is destroyed.
//!
//! The key goes first, in both regions, and that deletion may come from any pool of the domain. Only a node of the
//! segment's pool then asks the keepers, and only through Logkeeper's one admitted hand, `Maintenance::release`
//! (`law::release_admission`: the caller's own pool and a key retired in both buckets). Each keeper reads for itself
//! that both copies of the key are retired before it drops a record, and only its own signed answer says that the bytes
//! are gone. A successful `drop_segment` retires only the key. RTDB requests every release from its recorded duties.
//!
//! Logkeeper inspects a member without initiating a drop, including while its key is live.
//! RTDB sets the deadline and decides which duties an operator's destruction record can settle.
//! Logkeeper alone determines whether a member answered before that deadline.

use std::{future::Future, sync::Arc, time::Duration};

use futures::future::join_all;
use bijection_effects::Monotonic;
use logkeeper::{KeeperInspection, KeeperPort};
use logkeeper_contract::{
    DbRef, EndCause, Head, EvidenceVerifier, IdentityVerifier, Member, MemberAbsence, Predecessor, ReadResult, Refusal,
    ReleaseAnswer, RootBasis, SegmentHeader, SegmentId, SegmentRef, SignedDrop,
};

use super::{DatabaseLog, PoolLog, keeper_release_step as step, release_step};

/// RTDB's deadline for a read-only absence probe. Logkeeper times each drop and fence itself.
const ABSENCE_PROBE_TIMEOUT: Duration = Duration::from_secs(10);

/// A segment and the keepers that its genesis chose, which is all that asking them to drop it takes. A checked successor
/// names both, so a segment whose genesis no keeper describes any more can still be asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentKeepers {
    pub db: DbRef,
    pub segment: SegmentId,
    pub members: Vec<Member>,
    /// The genesis issue time in Unix milliseconds, taken from the segment or its retained header. A store that says it never held the segment
    /// counts only once no genesis that old can still reach it.
    pub issued_by_ms: u64,
}

impl SegmentKeepers {
    /// Whether both name the same segment with the same keepers. The segment binds the issue time too.
    pub fn names_the_same(&self, other: &Self) -> bool {
        release_step::same_duty(
            self.db == other.db, self.segment == other.segment, self.members == other.members,
            step::issued_ms(self.issued_by_ms, other.issued_by_ms),
        )
    }
}

impl From<&SegmentRef> for SegmentKeepers {
    fn from(segment: &SegmentRef) -> Self {
        Self { db: segment.db().clone(), segment: segment.id, members: segment.members().to_vec(), issued_by_ms: segment.genesis.issued_ms() }
    }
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

    /// The original store was silent or only an authenticated replacement answered.
    /// The operator's record stands for the original store's answer.
    pub fn store_destroyed(&self) -> bool { self.stated }
}

/// A member that did not say itself that it stores nothing of a segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Owing {
    pub(crate) member: Member,
    /// An answer, including an undecodable one, prevents assuming the original store is gone.
    pub(crate) answered: bool,
}

/// One inspection partitions the membership. The final replies and the
/// operator's decisions for the remaining stores belong to the same round.
pub(crate) struct Inspected {
    pub(crate) signed: Vec<SignedDrop>,
    pub(crate) owing: Vec<Owing>,
}

/// One segment of a walk down from the head.
enum Link {
    Opened(SegmentRef),
    Named { db: DbRef, id: SegmentId, members: Vec<Member> },
}

/// Use the same terminal cut as disposal. An inherited image does not make the parent's segments local.
fn ended_at_birth(rests: release_step::Rests, end: u64) -> bool {
    matches!(release_step::newest(release_step::Ended::Parked, rests, end, end), release_step::Newest::Never)
}

impl Link {
    fn named(header: &SegmentHeader) -> Self {
        Self::Named { db: header.db.clone(), id: header.id(), members: header.members.clone() }
    }
}

/// The keepers of a node's own pool. The handle is private and has one method, so RTDB can send them nothing else.
#[derive(Clone)]
pub(super) struct OwnKeepers(KeeperInspection);

impl OwnKeepers {
    async fn ask_empty(
        &self, monotonic: &dyn Monotonic, member: &Member, segment: SegmentId,
        issued_by_ms: u64, verifier: &dyn EvidenceVerifier,
    ) -> MemberAbsence {
        self.0.absence(member, segment, issued_by_ms, verifier.now(), monotonic.sleep(ABSENCE_PROBE_TIMEOUT)).await
    }
}

/// A duplicated request could let one silent reply mask an answer by the same keeper.
fn valid_requests(members: &[Member], owed: &[Member]) -> bool {
    owed.iter().enumerate().all(|(index, member)| {
        let repeated = owed.iter().take(index).any(|prior| prior.keeper == member.keeper);
        step::request_member(members.contains(member), repeated)
    })
}

/// A refused attempt supplies no evidence even if the request was empty. Silence must be explicit.
/// A missing, extra or misidentified reply cannot settle any duty.
fn released_members(
    answer: ReleaseAnswer, owed: &[Member], recorded: &[Member],
    segment: SegmentId, issued_by_ms: u64, verifier: &dyn IdentityVerifier,
) -> ReadResult<Option<Vec<MemberReleased>>> {
    let replies = match answer {
        ReleaseAnswer::NotAdmitted => return Ok(None),
        ReleaseAnswer::Asked { replies } => replies,
    };
    let in_order = replies.iter().zip(owed).all(|((member, _), requested)| member == requested);
    if !step::complete_round(owed.len(), replies.len(), in_order) {
        return Err(Refusal::Corrupted);
    }
    Ok(Some(replies.into_iter().filter_map(|(member, reply)| {
        let answer = reply.absence(&member, segment, issued_by_ms, verifier);
        let outstanding = signed_answer(&member, answer).err().map(|duty| duty.answered);
        step::recorded_release(outstanding, recorded.contains(&member)).map(|stated| MemberReleased { member, stated })
    }).collect()))
}

/// An authenticated replacement cannot speak for the original store.
/// Its reply leaves an operator's record of destruction applicable.
fn signed_answer(member: &Member, answer: MemberAbsence) -> Result<SignedDrop, Owing> {
    let reply = match answer {
        MemberAbsence::Empty(signed) => return Ok(signed),
        MemberAbsence::Silent => release_step::Reply::Silent,
        MemberAbsence::Reported(store) => release_step::Reply::Signed { same_store: store == member.store },
        MemberAbsence::Answered => release_step::Reply::Other,
    };
    Err(Owing { member: member.clone(), answered: release_step::answered(reply) })
}

impl PoolLog {
    /// Lets this handle ask the keepers of its own pool to release dropped segments. A handle of another pool gets none.
    pub fn with_own_keepers(mut self, port: Arc<dyn KeeperPort>) -> Self {
        self.own_keepers = Some(OwnKeepers(KeeperInspection::new(port)));
        self
    }
}

impl DatabaseLog {
    /// Ask every member once, preserving the exact signed answers for the archived genesis.
    /// Silence, a timeout and any non-final answer leave the member owing.
    pub(crate) async fn inspect_members(
        &self, db: &DbRef, segment: SegmentId, members: &[Member], issued_by_ms: u64,
    ) -> ReadResult<Inspected> {
        let Some(keepers) = release_step::inspection(
            self.own_keepers.as_ref(), db.same_database(&self.db), db.pool == self.db.pool,
        ) else {
            return Err(Refusal::NotInScope);
        };
        let (monotonic, verifier) = (self.monotonic.as_ref(), self.verifier.as_ref());
        let answers = join_all(members.iter().map(|member| {
            keepers.ask_empty(monotonic, member, segment, issued_by_ms, verifier)
        })).await;
        let mut inspected = Inspected { signed: Vec::new(), owing: Vec::new() };
        for (member, answer) in members.iter().zip(answers) {
            match signed_answer(member, answer) {
                Ok(signed) => inspected.signed.push(signed),
                Err(duty) => inspected.owing.push(duty),
            }
        }
        Ok(inspected)
    }

    /// Whether this node's pool is the one that must ask the keepers of `kept`.
    pub fn owns_keepers_of(&self, kept: &SegmentKeepers) -> bool {
        step::owns(
            self.own_keepers.as_ref(), kept.db.same_database(&self.db), kept.db.pool == self.db.pool,
        )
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
        if step::local_head(head.pool == self.db.pool, matches!(&head.value, Head::End { .. })) {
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
                Some(checkpoint) => {
                    let Some(own) = step::checkpoint_route(&checkpoint, checkpoint.db.same_database(&self.db)) else {
                        return Ok(false);
                    };
                    Link::named(own.genesis())
                }
                None => return Ok(step::uncheckpointed(match &head.value {
                    Head::Cold(image) => Some(matches!(&image.basis, RootBasis::Empty | RootBasis::Fork { .. })),
                    Head::End { cause: EndCause::Terminal { last: None, .. }, basis, end, .. } => {
                        let rests = match basis {
                            RootBasis::Empty => release_step::Rests::Nothing,
                            RootBasis::Fork { cap, .. } => release_step::Rests::Fork { cap: cap.0 },
                            _ => return Ok(true),
                        };
                        Some(ended_at_birth(rests, end.0))
                    }
                    Head::End { .. } | Head::Hot { .. } => None,
                })),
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
                Link::Named { db, id, members } => {
                    let read = self.segments.genesis(&db, id, &members).await.map(|segment| (segment.id.0, segment));
                    match step::opened(id.0, read) {
                        step::Opening::Follow(segment) => segment,
                        step::Opening::Hold => return Ok(true),
                        step::Opening::Corrupted => return Err(Refusal::Corrupted),
                    }
                }
            };
            at = match &segment.genesis.predecessor {
                // A roll keeps its pool. Only a park, which leaves a checkpoint, comes before a move.
                Predecessor::Segment { id, members, .. } => {
                    Link::Named { db: segment.db().clone(), id: *id, members: members.clone() }
                }
                Predecessor::Checkpoint(checkpoint) => {
                    let Some(own) = step::checkpoint_route(checkpoint, checkpoint.db.same_database(&self.db)) else {
                        return Ok(false);
                    };
                    Link::named(own.genesis())
                }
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

    /// Once the public head has moved or ended, exclude any delayed installation under its old tag
    /// before the final inventory. Even a failed head swap can leave a roster outside the chain.
    pub async fn departing_keepers(&self) -> ReadResult<Vec<SegmentKeepers>> {
        self.require_public_head()?;
        let heads = self.scoped_heads.as_ref().ok_or(Refusal::InvalidBasis)?;
        heads.fence_installations(&self.db).await?;
        let mut installed = heads.installed_keepers(&self.db).await?;
        installed.retain(|entry| entry.db.pool == self.db.pool);
        Ok(installed)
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
            Some(heads) => {
                if only.is_none() {
                    heads.fence_installations(&self.db).await.map_err(crate::log_error)?;
                }
                heads.hand_over_installed(&self.db, only, owe).await
            }
            None => Ok(()),
        }
    }

    /// Logkeeper admits the owning pool's request once the exact segment key is retired in both regions.
    /// `None` means it did not admit the request. Only an admitted round can settle the row.
    /// Logkeeper reports the complete attempt for each member. An original-store answer or an
    /// unauthenticated response defeats an operator record even if a later request timed out.
    /// Only a final signed answer from the original store can then settle the duty.
    pub async fn release_members(
        &self, kept: &SegmentKeepers, owed: &[Member], recorded: &[Member],
    ) -> ReadResult<Option<Vec<MemberReleased>>> {
        let valid = step::in_scope(kept.db.same_database(&self.db), valid_requests(&kept.members, owed));
        match release_step::may_ask(valid, self.owns_keepers_of(kept)) {
            release_step::Ask::Asks => {}
            release_step::Ask::Mismatch => return Err(Refusal::InvalidBasis),
            release_step::Ask::OtherPool => return Err(Refusal::NotInScope),
        }
        let answer = self.maintenance.release(&kept.db, kept.segment, owed).await?;
        released_members(answer, owed, recorded, kept.segment, kept.issued_by_ms, self.verifier.now())
    }

    /// Simulates an external release in tests that retire a key directly without RTDB's ledger.
    /// Require a final signed answer from at least one of the recorded stores.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn release_fixture(&self, segment: &SegmentRef) -> ReadResult<()> {
        let members = segment.members();
        let answer = self.maintenance.release(segment.db(), segment.id, members).await?;
        match released_members(answer, members, &[], segment.id, segment.genesis.issued_ms(), self.verifier.now())? {
            None => Err(Refusal::InvalidBasis),
            Some(released) if released.is_empty() => Err(Refusal::Unreachable),
            Some(_) => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{ClockBounds, DropState, KeeperId, ReleaseReply, StoreIncarnation, Zone};
    use logkeeper_testkit::TestIdentities;

    use super::*;

    #[test]
    fn only_a_terminal_cut_at_the_exact_birth_has_no_local_chain() {
        use release_step::Rests;
        assert!(ended_at_birth(Rests::Nothing, 0));
        assert!(!ended_at_birth(Rests::Nothing, 1));
        assert!(ended_at_birth(Rests::Fork { cap: 8 }, 8));
        assert!(!ended_at_birth(Rests::Fork { cap: 8 }, 7));
        assert!(!ended_at_birth(Rests::Fork { cap: 8 }, 9));
        assert!(!ended_at_birth(Rests::Lost, 0));
    }

    #[test]
    fn only_the_owning_pool_can_inspect_the_segment() {
        use release_step::inspection;
        assert_eq!(inspection(Some(7), true, true), Some(7));
        assert_eq!(inspection(Some(7), false, true), None);
        assert_eq!(inspection(Some(7), true, false), None);
        assert_eq!(inspection(None::<u8>, true, true), None);
    }

    #[test]
    fn a_refusal_is_distinct_from_an_admitted_round_without_releases() {
        let member = Member { keeper: KeeperId(1), zone: Zone::new("z1").unwrap(), store: StoreIncarnation(1) };
        let identities = TestIdentities::new();
        let requested = std::slice::from_ref(&member);
        for owed in [requested, &[]] {
            assert_eq!(released_members(ReleaseAnswer::NotAdmitted, owed, requested, SegmentId(1), 1, &identities), Ok(None));
        }
        let empty = ReleaseAnswer::Asked { replies: Vec::new() };
        assert_eq!(released_members(empty, &[], requested, SegmentId(1), 1, &identities), Ok(Some(Vec::new())));
    }

    #[test]
    fn destruction_requires_explicit_silence_or_only_an_authenticated_replacement() {
        let identities = TestIdentities::new();
        let member = Member { keeper: KeeperId(1), zone: Zone::new("z1").unwrap(), store: StoreIncarnation(1) };
        let other = Member { store: StoreIncarnation(2), ..member.clone() };
        let segment = SegmentId(9);
        let requested = std::slice::from_ref(&member);
        let judge = |replies, recorded: &[Member]| {
            released_members(ReleaseAnswer::Asked { replies }, requested, recorded, segment, 1, &identities)
        };
        let release = |reply, recorded: &[Member]| {
            judge(vec![(member.clone(), reply)], recorded).unwrap().unwrap().into_iter()
                .map(|gone| gone.store_destroyed()).collect::<Vec<_>>()
        };
        let signer = identities.issue(member.keeper, member.zone.clone());
        let signed = |store, state, answered_before| ReleaseReply::Signed {
            signed: SignedDrop::sign(&signer, store, segment, state, 1_000, ClockBounds::DEFAULT).unwrap(),
            answered_before,
        };
        assert_eq!(release(ReleaseReply::Silent, requested), [true]);
        assert!(release(ReleaseReply::Silent, &[]).is_empty());
        assert!(release(ReleaseReply::Silent, std::slice::from_ref(&other)).is_empty());
        assert!(release(ReleaseReply::Answered, requested).is_empty());
        assert!(release(signed(member.store, DropState::Absent, false), requested).is_empty());
        assert_eq!(release(signed(other.store, DropState::Dropped, false), requested), [true]);
        assert!(release(signed(other.store, DropState::Dropped, true), requested).is_empty());
        assert_eq!(release(signed(member.store, DropState::Dropped, true), requested), [false]);
        assert_eq!(release(signed(member.store, DropState::Dropped, false), &[]), [false]);
        assert!(valid_requests(requested, requested));
        assert!(!valid_requests(requested, &[member.clone(), member.clone()]));
        assert!(!valid_requests(requested, std::slice::from_ref(&other)));
        let duplicate = vec![(member.clone(), ReleaseReply::Answered), (member.clone(), ReleaseReply::Silent)];
        assert!(matches!(judge(duplicate, requested), Err(Refusal::Corrupted)));
        assert!(matches!(judge(Vec::new(), requested), Err(Refusal::Corrupted)));
        assert!(matches!(judge(vec![(other, ReleaseReply::Silent)], requested), Err(Refusal::Corrupted)));
    }

    #[test]
    fn a_release_round_preserves_request_order_and_cannot_repeat_a_keeper_under_another_store() {
        let first = Member { keeper: KeeperId(1), zone: Zone::new("z1").unwrap(), store: StoreIncarnation(1) };
        let other_store = Member { store: StoreIncarnation(2), ..first.clone() };
        let duplicate = [first.clone(), other_store];
        assert!(!valid_requests(&duplicate, &duplicate));

        let second = Member { keeper: KeeperId(2), zone: Zone::new("z2").unwrap(), store: StoreIncarnation(2) };
        let members = [first.clone(), second.clone()];
        assert!(valid_requests(&members, &members));
        let judge = |replies| {
            released_members(ReleaseAnswer::Asked { replies }, &members, &members, SegmentId(1), 1, &TestIdentities::new())
        };
        let reply = |member: &Member| (member.clone(), ReleaseReply::Silent);
        assert!(matches!(judge(vec![reply(&second), reply(&first)]), Err(Refusal::Corrupted)));
        assert!(matches!(judge(vec![reply(&first)]), Err(Refusal::Corrupted)));
        assert!(matches!(judge(vec![reply(&first), reply(&second), reply(&first)]), Err(Refusal::Corrupted)));
        let released = judge(vec![reply(&first), reply(&second)]).unwrap().unwrap();
        assert!(released.iter().map(MemberReleased::member).eq(members.iter()));
        assert!(released.iter().all(MemberReleased::store_destroyed));
    }

    #[test]
    fn only_a_final_absence_releases_the_member_without_a_destruction_record() {
        let member = Member { keeper: KeeperId(1), zone: Zone::new("z1").unwrap(), store: StoreIncarnation(1) };
        let signer = TestIdentities::new().issue(member.keeper, member.zone.clone());
        let signed = SignedDrop::sign(&signer, member.store, SegmentId(1), DropState::Dropped, 1_000, ClockBounds::DEFAULT).unwrap();
        assert_eq!(signed_answer(&member, MemberAbsence::Empty(signed.clone())), Ok(signed));
        for (reply, answered) in [
            (MemberAbsence::Silent, false),
            (MemberAbsence::Reported(StoreIncarnation(2)), false),
            (MemberAbsence::Reported(member.store), true),
            (MemberAbsence::Answered, true),
        ] {
            assert_eq!(signed_answer(&member, reply), Err(Owing { member: member.clone(), answered }));
        }
    }
}
