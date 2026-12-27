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

use std::time::Duration;

use futures::future::join_all;
use bijection_effects::Monotonic;
use logkeeper::KeeperInspection;
use logkeeper_contract::{
    CellId, Checkpoint, DbRef, EndCause, Head, EvidenceVerifier, IdentityVerifier, Member, MemberAbsence, PoolId, Predecessor, ReadResult, Refusal,
    ParkedEvidence, ReleaseAnswer, RootBasis, Scope, SegmentHeader, SegmentId, SegmentRef, SignedDrop, Versioned,
};
use rtdb_store::register::{Cell, Observed, RegisterKey};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{DatabaseLog, DepartingKeeper, DepartureCursor, PoolLog, keeper_destruction_family, keeper_release_step as step, release_step};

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

/// The operator's create-only register payload. A proposed write alone proves nothing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DestroyedKeeperStore {
    pub keeper: Uuid,
    pub store: Uuid,
    /// How the operator knows, for the audit.
    pub statement: String,
}

pub const MAX_DESTROYED_STORE_STATEMENT: usize = 1024;

impl DestroyedKeeperStore {
    pub fn key(cell: &Cell, keeper: Uuid, store: Uuid) -> rtdb_value::error::Result<RegisterKey> {
        keeper_destruction_family().key(cell.as_str(), &[&keeper.simple().to_string(), &store.simple().to_string()])
    }
}

/// An operator's durable statement for one cell, keeper and store incarnation.
/// Only a typed register observation binds the payload to the key where it was read.
///
/// ```compile_fail,E0308
/// # async fn settle(log: &rtdb_log::DatabaseLog, receipt: &rtdb_log::KeeperJournaled<rtdb_log::database_scope::SegmentKeepers>) {
/// let kept = receipt.roster();
/// let _ = log.release_members(receipt, &kept.members, &kept.members).await;
/// # }
/// ```
#[derive(Debug)]
pub struct RecordedStoreDestruction {
    cell: Cell,
    record: DestroyedKeeperStore,
}

impl RecordedStoreDestruction {
    pub fn observed(cell: &Cell, read: Observed<DestroyedKeeperStore>) -> rtdb_value::error::Result<Option<Self>> {
        let Some(record) = read.value() else { return Ok(None) };
        let key = DestroyedKeeperStore::key(cell, record.keeper, record.store)?;
        let same_key = read.key() == &key;
        let trimmed = record.statement.trim().len();
        let bytes = record.statement.len();
        Ok(step::recorded_destruction(read, same_key, trimmed, bytes, MAX_DESTROYED_STORE_STATEMENT)
            .and_then(Observed::into_held)
            .map(|held| Self { cell: cell.clone(), record: held.value }))
    }

    pub fn into_statement(self) -> String { self.record.statement }

    fn covers(&self, cell: &str, member: &Member) -> bool {
        step::destruction_covers(
            self.cell.as_str() == cell, self.record.keeper.as_u128(), self.record.store.as_u128(), member.keeper.0, member.store.0,
        )
    }
}

/// One genesis member's release, from its final signed answer or a recorded destruction
/// consistent with the admitted round. Only [`DatabaseLog::release_members`] makes one.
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

/// Where a walk stands. It ends once it knows whether the pool still keeps a live segment.
enum Walk {
    At(Link),
    Ends { kept: bool },
}

/// Whether a head without a checkpoint of its own never opened a segment here, where its image says so.
fn without_own_segment(head: &Head) -> Option<bool> {
    match head {
        Head::Cold(image) => Some(matches!(&image.basis, RootBasis::Empty | RootBasis::Fork { .. })),
        Head::End { cause: EndCause::Terminal { last: None, .. }, basis, end, .. } => {
            let rests = match basis {
                RootBasis::Empty => release_step::Rests::Nothing,
                RootBasis::Fork { cap, .. } => release_step::Rests::Fork { cap: cap.0 },
                _ => return None,
            };
            Some(ended_at_birth(rests, end.0))
        }
        Head::End { .. } | Head::Hot { .. } => None,
    }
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

/// The tier's original cell and pool remain fixed even when a caller changes a log address.
#[derive(Clone)]
pub(super) struct OwnKeepers {
    scope: Scope,
    inspection: KeeperInspection,
}

impl OwnKeepers {
    pub(super) fn new(scope: Scope, inspection: KeeperInspection) -> Self {
        Self { scope, inspection }
    }

    pub(super) fn serves(&self, cell: &CellId, pool: &PoolId) -> bool {
        self.scope.cell == *cell && self.scope.pool == *pool
    }

    async fn ask_empty(
        &self, monotonic: &dyn Monotonic, member: &Member, segment: SegmentId,
        issued_by_ms: u64, verifier: &dyn EvidenceVerifier,
    ) -> MemberAbsence {
        self.inspection.absence(member, segment, issued_by_ms, verifier.now(), monotonic.sleep(ABSENCE_PROBE_TIMEOUT)).await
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
    answer: ReleaseAnswer, owed: &[Member], cell: &str, recorded: &[RecordedStoreDestruction],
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
        let destroyed = recorded.iter().any(|evidence| evidence.covers(cell, &member));
        step::recorded_release(outstanding, destroyed).map(|stated| MemberReleased { member, stated })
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
    /// Fixtures that build a pool without a node tier must supply their own inspection client.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn with_own_keepers(mut self, port: std::sync::Arc<dyn logkeeper::KeeperPort>) -> Self {
        self.own_keepers = Some(OwnKeepers::new(self.scope.clone(), KeeperInspection::new(port)));
        self
    }
}

impl DatabaseLog {
    pub(super) fn local_keepers(&self) -> Option<&OwnKeepers> {
        self.own_keepers.as_ref().filter(|owner| owner.serves(&self.db.cell, &self.db.pool))
    }

    /// Ask every member once, preserving the exact signed answers for the archived genesis.
    /// Silence, a timeout and any non-final answer leave the member owing.
    pub(crate) async fn inspect_members(
        &self, db: &DbRef, segment: SegmentId, members: &[Member], issued_by_ms: u64,
    ) -> ReadResult<Inspected> {
        let Some(keepers) = release_step::inspection(
            self.local_keepers(), db.same_database(&self.db), db.pool == self.db.pool,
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
            self.local_keepers(), kept.db.same_database(&self.db), kept.db.pool == self.db.pool,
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
        let mut at = match self.first_link(&head).await? {
            Walk::At(link) => link,
            Walk::Ends { kept } => return Ok(kept),
        };
        loop {
            if let Some(kept) = self.link_kept(&at).await { return Ok(kept); }
            at = match self.older_link(at).await? {
                Walk::At(link) => link,
                Walk::Ends { kept } => return Ok(kept),
            };
        }
    }

    /// Where a walk below `head` starts.
    async fn first_link(&self, head: &Versioned<Head>) -> ReadResult<Walk> {
        Ok(match &head.value {
            Head::Hot { genesis, .. } => Walk::At(Link::Opened(SegmentRef::new(genesis.clone()))),
            Head::End { cause: EndCause::Terminal { last: Some(last), .. }, .. } =>
                Walk::At(Link::Opened(SegmentRef::new((**last).clone()))),
            Head::End { cause: EndCause::Lost { .. }, .. } => match self.lost_segment(head).await? {
                Some(lost) => Walk::At(Link::Opened(lost)),
                None => Walk::Ends { kept: true },
            },
            Head::Cold(_) | Head::End { .. } => match head.value.checkpoint() {
                Some(checkpoint) => self.own_checkpoint(checkpoint),
                None => Walk::Ends { kept: step::uncheckpointed(without_own_segment(&head.value)) },
            },
        })
    }

    /// A checkpoint of this database names the segment below it. An inherited one ends the walk.
    fn own_checkpoint(&self, checkpoint: &Checkpoint) -> Walk {
        match step::checkpoint_route(checkpoint, checkpoint.db.same_database(&self.db)) {
            Some(own) => Walk::At(Link::named(own.genesis())),
            None => Walk::Ends { kept: false },
        }
    }

    /// Whether the key of the segment at `at` settles the walk, or none where an older segment has to.
    async fn link_kept(&self, at: &Link) -> Option<bool> {
        let (db, id) = match at {
            Link::Opened(segment) => (segment.db(), segment.id),
            Link::Named { db, id, .. } => (db, *id),
        };
        match release_step::seen(self.segment_key_state(db, id).await.is_tombstoned(), db.pool == self.db.pool) {
            release_step::Seen::AllGone => Some(false),
            release_step::Seen::Kept => Some(true),
            release_step::Seen::Older => None,
        }
    }

    /// The link that the genesis at `at` names as its predecessor.
    async fn older_link(&self, at: Link) -> ReadResult<Walk> {
        let segment = match at {
            Link::Opened(segment) => segment,
            Link::Named { db, id, members } => {
                let read = self.segments().genesis(&db, id, &members).await.map(|segment| (segment.id.0, segment));
                match step::opened(id.0, read) {
                    step::Opening::Follow(segment) => segment,
                    step::Opening::Hold => return Ok(Walk::Ends { kept: true }),
                    step::Opening::Corrupted => return Err(Refusal::Corrupted),
                }
            }
        };
        Ok(match &segment.genesis.predecessor {
            // A roll keeps its pool. Only a park, which leaves a checkpoint, comes before a move.
            Predecessor::Segment { id, members, .. } => {
                Walk::At(Link::Named { db: segment.db().clone(), id: *id, members: members.clone() })
            }
            Predecessor::Checkpoint(checkpoint) => self.own_checkpoint(checkpoint),
            _ => Walk::Ends { kept: false },
        })
    }

    /// The keepers of every segment that a head of this database installed or tried to install, until
    /// [`Self::hand_over_installed`]. A segment that is in neither this answer nor the collection ledger never held
    /// a record. Only an unregistered fixture has no installation directory.
    pub async fn installed_keepers(&self) -> ReadResult<Vec<SegmentKeepers>> {
        match &self.view.registers {
            super::HeadAuthority::Scoped(heads) => heads.installed_keepers(&self.db).await,
            #[cfg(any(test, feature = "test-fixtures"))]
            super::HeadAuthority::UnregisteredFixture => Ok(Vec::new()),
        }
    }

    /// Close an unadmitted attempt before its journal receipt replaces the
    /// register entry. End can cover other pools of this database as well.
    pub async fn close_uninstalled(
        &self, receipt: &crate::KeeperJournaled<SegmentKeepers>,
    ) -> rtdb_value::error::Result<()> {
        self.require_public_head().map_err(crate::log_error)?;
        let entry = receipt.roster();
        if !entry.db.same_database(&self.db) { return Err(crate::log_error(Refusal::InvalidBasis)); }
        let Some(heads) = self.scoped_heads() else { return Err(crate::log_error(Refusal::InvalidBasis)); };
        let Some(expected) = heads.withdraw_preparation(entry).await.map_err(crate::log_error)? else { return Ok(()) };
        let evidence = ParkedEvidence::Abandoned { db: &entry.db, segment: entry.segment, expected };
        self.view.maintenance.drop_parked_orphan_key(&entry.db, entry.segment, evidence).await.map_err(crate::refusal::write_error)?;
        let retired = self.confirm_tombstoned_segment_drop(entry.segment).await?.ok_or_else(|| crate::log_error(Refusal::Busy))?;
        heads.close_preparation(entry, expected, &retired).await.map_err(crate::log_error)
    }

    /// Ask Logkeeper to judge an unused installation. A stale preparation
    /// that lost to admission must never fall through to a different proof.
    pub async fn retire_departing_orphan(
        &self, departure: &DepartingKeeper, receipt: &crate::KeeperJournaled<SegmentKeepers>,
        prefix: Option<&rtdb_log_release::RetiredParkedPrefix>,
    ) -> rtdb_value::error::Result<Option<super::RegionalSegmentDrop>> {
        let entry = receipt.roster();
        self.require_public_head().map_err(crate::log_error)?;
        if !departure.roster().names_the_same(entry) { return Err(crate::log_error(Refusal::InvalidBasis)); }
        if !self.owns_keepers_of(entry) { return Err(crate::log_error(Refusal::NotInScope)); }
        if departure.is_preparation() {
            self.close_uninstalled(receipt).await?;
            return self.confirm_tombstoned_segment_drop(entry.segment).await;
        }
        if matches!(self.segment_key_state(&entry.db, entry.segment).await,
            super::SegmentKeyState::Live | super::SegmentKeyState::Unsettled)
            && !self.drop_departing_key(departure, receipt, prefix).await?
        {
            return Ok(None);
        }
        self.confirm_tombstoned_segment_drop(entry.segment).await
    }

    /// Whether Logkeeper retired the key of an unused installation. It refuses one that still needs a proof.
    async fn drop_departing_key(
        &self, departure: &DepartingKeeper, receipt: &crate::KeeperJournaled<SegmentKeepers>,
        prefix: Option<&rtdb_log_release::RetiredParkedPrefix>,
    ) -> rtdb_value::error::Result<bool> {
        let entry = receipt.roster();
        let evidence = if departure.needs_walk() {
            match prefix {
                Some(receipt) => ParkedEvidence::RetiredPrefix(receipt.checkpoint()),
                None => ParkedEvidence::Walk,
            }
        } else {
            let heads = self.scoped_heads().ok_or_else(|| crate::log_error(Refusal::InvalidBasis))?;
            let Some(expected) = heads.exclude_attempt(receipt).await.map_err(crate::log_error)? else { return Ok(false) };
            ParkedEvidence::Excluded { db: &entry.db, segment: entry.segment, expected }
        };
        match self.view.maintenance.drop_parked_orphan_key(&entry.db, entry.segment, evidence).await {
            Ok(()) => Ok(true),
            Err(logkeeper_contract::WriteError::Definite(Refusal::Needed { .. })) => Ok(false),
            Err(error) => Err(crate::refusal::write_error(error)),
        }
    }

    /// Read one bounded page. A page of foreign entries can have a continuation.
    pub async fn departure_page(
        &self, after: Option<DepartureCursor>, limit: usize,
    ) -> ReadResult<(Vec<DepartingKeeper>, Option<DepartureCursor>)> {
        self.require_public_head()?;
        let heads = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        heads.departure_page(&self.db, after, limit).await
    }

    /// The final census checks the departing pool count under the same tag that
    /// advances the fence. A delayed installation loses its tag or keeps the hold.
    pub async fn fence_departure(&self) -> ReadResult<bool> {
        self.require_public_head()?;
        let heads = self.scoped_heads().ok_or(Refusal::InvalidBasis)?;
        heads.installations_clear(&self.db).await
    }

    /// One bounded page from every pool after End. Start without a cursor
    /// to fence delayed registrations before reading the first page.
    pub async fn terminal_roster_page(
        &self, after: Option<DepartureCursor>,
    ) -> ReadResult<(Vec<SegmentKeepers>, Option<DepartureCursor>)> {
        self.require_public_head()?;
        match &self.view.registers {
            super::HeadAuthority::Scoped(heads) => heads.terminal_roster_page(&self.db, after).await,
            #[cfg(any(test, feature = "test-fixtures"))]
            super::HeadAuthority::UnregisteredFixture => Ok((Vec::new(), None)),
        }
    }

    /// One listed segment, or the complete fenced inventory after End. Reading never forgets an entry.
    pub async fn installed_for_handover(&self, only: Option<SegmentId>) -> ReadResult<Vec<SegmentKeepers>> {
        match &self.view.registers {
            super::HeadAuthority::Scoped(heads) => heads.installed_for_handover(&self.db, only).await,
            #[cfg(any(test, feature = "test-fixtures"))]
            super::HeadAuthority::UnregisteredFixture => Ok(Vec::new()),
        }
    }

    /// Forget at most 32 exact rosters durably accepted by the keeper journal. A crash before
    /// the tagged write leaves both copies and the ledger can repeat the handover.
    pub async fn hand_over_installed(&self, receipts: &[crate::KeeperJournaled<SegmentKeepers>]) -> ReadResult<()> {
        match &self.view.registers {
            super::HeadAuthority::Scoped(heads) => heads.hand_over_installed(&self.db, receipts).await,
            #[cfg(any(test, feature = "test-fixtures"))]
            super::HeadAuthority::UnregisteredFixture => Ok(()),
        }
    }

    /// Logkeeper admits the owning pool's request once the exact segment key is retired in both regions.
    /// `None` means it did not admit the request. Only an admitted round can settle the row.
    /// Logkeeper reports the complete attempt for each member. An original-store answer or an
    /// unauthenticated response defeats an operator record even if a later request timed out.
    /// Only a final signed answer from the original store can then settle the duty.
    ///
    /// ```compile_fail,E0308
    /// # async fn unjournaled(log: &rtdb_log::DatabaseLog, kept: &rtdb_log::database_scope::SegmentKeepers) {
    /// let _ = log.release_members(kept, &kept.members, &[]).await;
    /// # }
    /// ```
    pub async fn release_members(
        &self, receipt: &crate::KeeperJournaled<SegmentKeepers>, owed: &[Member], recorded: &[RecordedStoreDestruction],
    ) -> ReadResult<Option<Vec<MemberReleased>>> {
        let kept = receipt.roster();
        let valid = step::in_scope(kept.db.same_database(&self.db), valid_requests(&kept.members, owed));
        match release_step::may_ask(valid, self.owns_keepers_of(kept)) {
            release_step::Ask::Asks => {}
            release_step::Ask::Mismatch => return Err(Refusal::InvalidBasis),
            release_step::Ask::OtherPool => return Err(Refusal::NotInScope),
        }
        let answer = self.view.maintenance.release(&kept.db, kept.segment, owed).await?;
        released_members(answer, owed, self.db.cell.as_str(), recorded, kept.segment, kept.issued_by_ms, self.verifier.now())
    }

    /// Simulates an external release in tests that retire a key directly without RTDB's ledger.
    /// Require a final signed answer from at least one of the recorded stores.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn release_fixture(&self, segment: &SegmentRef) -> ReadResult<()> {
        let members = segment.members();
        let answer = self.view.maintenance.release(segment.db(), segment.id, members).await?;
        match released_members(answer, members, self.db.cell.as_str(), &[], segment.id, segment.genesis.issued_ms(), self.verifier.now())? {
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
    use rtdb_store::register::RegisterStore;

    use super::*;

    async fn recorded(cell: &str, member: &Member) -> RecordedStoreDestruction {
        let cell = Cell::new(cell);
        let register = RegisterStore::in_memory().family(keeper_destruction_family());
        let value = DestroyedKeeperStore {
            keeper: Uuid::from_u128(member.keeper.0), store: Uuid::from_u128(member.store.0),
            statement: "The operator removed the volume.".to_owned(),
        };
        let key = DestroyedKeeperStore::key(&cell, value.keeper, value.store).unwrap();
        register.create(&key, &value).await.unwrap();
        RecordedStoreDestruction::observed(&cell, register.observe(&key).await.unwrap()).unwrap().unwrap()
    }

    #[tokio::test]
    async fn a_destruction_statement_must_match_its_register_and_retain_an_audit_reason() {
        let cell = Cell::new("one");
        let keeper = Uuid::from_u128(1);
        let store = Uuid::from_u128(2);
        let key = DestroyedKeeperStore::key(&cell, keeper, store).unwrap();
        let valid = DestroyedKeeperStore { keeper, store, statement: "destroyed".to_owned() };
        for value in [
            DestroyedKeeperStore { keeper: Uuid::from_u128(3), ..valid.clone() },
            DestroyedKeeperStore { store: Uuid::from_u128(3), ..valid.clone() },
            DestroyedKeeperStore { statement: "   ".to_owned(), ..valid.clone() },
            DestroyedKeeperStore { statement: "x".repeat(MAX_DESTROYED_STORE_STATEMENT + 1), ..valid.clone() },
        ] {
            let register = RegisterStore::in_memory().family(keeper_destruction_family());
            register.create(&key, &value).await.unwrap();
            let read = register.observe(&key).await.unwrap();
            assert!(RecordedStoreDestruction::observed(&cell, read).unwrap().is_none());
        }
        let register = RegisterStore::in_memory().family(keeper_destruction_family());
        register.create(&key, &valid).await.unwrap();
        let read = register.observe(&key).await.unwrap();
        assert!(RecordedStoreDestruction::observed(&Cell::new("two"), read).unwrap().is_none());

        let unrelated = register.key(cell.as_str(), &["unrelated"]).unwrap();
        register.create(&unrelated, &valid).await.unwrap();
        let read = register.observe(&unrelated).await.unwrap();
        assert!(RecordedStoreDestruction::observed(&cell, read).unwrap().is_none());
    }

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

    #[tokio::test]
    async fn a_refusal_is_distinct_from_an_admitted_round_without_releases() {
        let member = Member { keeper: KeeperId(1), zone: Zone::new("z1").unwrap(), store: StoreIncarnation(1) };
        let identities = TestIdentities::new();
        let requested = std::slice::from_ref(&member);
        let evidence = &[recorded("c", &member).await];
        for owed in [requested, &[]] {
            assert_eq!(released_members(ReleaseAnswer::NotAdmitted, owed, "c", evidence, SegmentId(1), 1, &identities), Ok(None));
        }
        let empty = ReleaseAnswer::Asked { replies: Vec::new() };
        assert_eq!(released_members(empty, &[], "c", evidence, SegmentId(1), 1, &identities), Ok(Some(Vec::new())));
    }

    #[tokio::test]
    async fn destruction_requires_explicit_silence_or_only_an_authenticated_replacement() {
        let identities = TestIdentities::new();
        let member = Member { keeper: KeeperId(1), zone: Zone::new("z1").unwrap(), store: StoreIncarnation(1) };
        let other = Member { store: StoreIncarnation(2), ..member.clone() };
        let segment = SegmentId(9);
        let requested = std::slice::from_ref(&member);
        let evidence = &[recorded("c", &member).await];
        let judge = |replies, recorded: &[RecordedStoreDestruction]| {
            released_members(ReleaseAnswer::Asked { replies }, requested, "c", recorded, segment, 1, &identities)
        };
        let release = |reply, recorded: &[RecordedStoreDestruction]| {
            judge(vec![(member.clone(), reply)], recorded).unwrap().unwrap().into_iter()
                .map(|gone| gone.store_destroyed()).collect::<Vec<_>>()
        };
        let signer = identities.issue(member.keeper, member.zone.clone());
        let signed = |store, state, answered_before| ReleaseReply::Signed {
            signed: SignedDrop::sign(&signer, store, segment, state, 1_000, ClockBounds::DEFAULT).unwrap(),
            answered_before,
        };
        assert_eq!(release(ReleaseReply::Silent, evidence), [true]);
        assert!(release(ReleaseReply::Silent, &[]).is_empty());
        let other_keeper = Member { keeper: KeeperId(2), ..member.clone() };
        assert!(release(ReleaseReply::Silent, &[recorded("other", &member).await]).is_empty());
        assert!(release(ReleaseReply::Silent, &[recorded("c", &other_keeper).await]).is_empty());
        assert!(release(ReleaseReply::Silent, &[recorded("c", &other).await]).is_empty());
        assert!(release(ReleaseReply::Answered, evidence).is_empty());
        assert!(release(signed(member.store, DropState::Absent, false), evidence).is_empty());
        assert_eq!(release(signed(other.store, DropState::Dropped, false), evidence), [true]);
        assert!(release(signed(other.store, DropState::Dropped, true), evidence).is_empty());
        assert_eq!(release(signed(member.store, DropState::Dropped, true), evidence), [false]);
        assert_eq!(release(signed(member.store, DropState::Dropped, false), &[]), [false]);
        assert!(valid_requests(requested, requested));
        assert!(!valid_requests(requested, &[member.clone(), member.clone()]));
        assert!(!valid_requests(requested, std::slice::from_ref(&other)));
        let duplicate = vec![(member.clone(), ReleaseReply::Answered), (member.clone(), ReleaseReply::Silent)];
        assert!(matches!(judge(duplicate, evidence), Err(Refusal::Corrupted)));
        assert!(matches!(judge(Vec::new(), evidence), Err(Refusal::Corrupted)));
        assert!(matches!(judge(vec![(other, ReleaseReply::Silent)], evidence), Err(Refusal::Corrupted)));
    }

    #[tokio::test]
    async fn a_release_round_preserves_request_order_and_cannot_repeat_a_keeper_under_another_store() {
        let first = Member { keeper: KeeperId(1), zone: Zone::new("z1").unwrap(), store: StoreIncarnation(1) };
        let other_store = Member { store: StoreIncarnation(2), ..first.clone() };
        let duplicate = [first.clone(), other_store];
        assert!(!valid_requests(&duplicate, &duplicate));

        let second = Member { keeper: KeeperId(2), zone: Zone::new("z2").unwrap(), store: StoreIncarnation(2) };
        let members = [first.clone(), second.clone()];
        assert!(valid_requests(&members, &members));
        let evidence = &[recorded("c", &first).await, recorded("c", &second).await];
        let judge = |replies| {
            released_members(ReleaseAnswer::Asked { replies }, &members, "c", evidence, SegmentId(1), 1, &TestIdentities::new())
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
