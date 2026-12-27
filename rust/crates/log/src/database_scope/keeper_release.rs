//! RTDB inspects each recorded store after Logkeeper has trimmed or disposed of the log.
//! Inspection alone never authorizes retirement.
//!
//! Logkeeper inspects a member without initiating a drop, including while its key is live.
//! RTDB sets the deadline and decides which duties an operator's destruction record can settle.
//! Logkeeper alone determines whether a member answered before that deadline.

use std::time::Duration;

use futures::future::join_all;
use logkeeper_effects::Monotonic;
use logkeeper::KeeperInspection;
use logkeeper_contract::{
    Checkpoint, DurablePoint, EndCause, Head, EvidenceVerifier, LogRef, Member, MemberAbsence, Predecessor, ReadResult, Cause,
    SegmentHeader, SegmentId, SegmentRef, SignedDrop, Versioned,
};
use rtdb_domain::{names::CellName, placement::{DbRef, PoolId, Scope}};
use rtdb_store::register::{Cell, Observed};
use rtdb_cell_evidence::{DestroyedKeeperStore, MAX_DESTROYED_STORE_STATEMENT};
#[cfg(test)]
use rtdb_cell_evidence::destruction_family::keeper_destruction_family;
use uuid::Uuid;

use crate::log_address::{self, log_ref};

use super::{DatabaseLog, DepartingKeeper, DepartureCursor, PoolLog, keeper_release_step as step, release_step};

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

    /// The keepers that the genesis of `segment` chose. Refuses the log of no database of RTDB.
    pub fn of(segment: &SegmentRef) -> ReadResult<Self> {
        Self::named(segment.log_ref(), segment.id, segment.members(), segment.genesis.issued_ms())
    }

    pub(super) fn named(log: &LogRef, segment: SegmentId, members: &[Member], issued_by_ms: u64) -> ReadResult<Self> {
        let db = log_address::database(log).map_err(|_| Cause::Corrupted)?;
        Ok(Self { db, segment, members: members.to_vec(), issued_by_ms })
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
    Named { log_ref: LogRef, id: SegmentId, members: Vec<Member> },
}

/// Where a walk stands. It ends once it knows whether the pool still keeps a live segment.
enum Walk {
    At(Link),
    Ends { kept: bool },
}

/// Whether a head without a checkpoint never opened a segment here, where it says so.
fn without_own_segment(head: &Head) -> Option<bool> {
    match head {
        Head::Sealed { proof, .. } => Some(matches!(proof, DurablePoint::Empty)),
        Head::Ended { cut, cause: EndCause::Closed { last: None, proof: DurablePoint::Empty, .. } } => Some(ended_at_birth(cut.through.0)),
        Head::Ended { .. } | Head::Open { .. } => None,
    }
}

/// Use the same terminal cut as disposal.
fn ended_at_birth(end: u64) -> bool {
    matches!(release_step::newest(release_step::Ended::Parked, release_step::Rests::Nothing, end, end), release_step::Newest::Never)
}

impl Link {
    fn named(header: &SegmentHeader) -> Self {
        Self::Named { log_ref: header.log_ref.clone(), id: header.id(), members: header.members.clone() }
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

    pub(super) fn serves(&self, cell: &CellName, pool: &PoolId) -> bool {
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
    owing: &[Owing], owed: &[Member], cell: &str, recorded: &[RecordedStoreDestruction],
) -> Vec<MemberReleased> {
    owed.iter().filter_map(|member| {
        let outstanding = owing.iter().find(|duty| duty.member == *member).map(|duty| duty.answered);
        let destroyed = recorded.iter().any(|evidence| evidence.covers(cell, member));
        step::recorded_release(outstanding, destroyed).map(|stated| MemberReleased { member: member.clone(), stated })
    }).collect()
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
        &self, log: &LogRef, segment: SegmentId, members: &[Member], issued_by_ms: u64,
    ) -> ReadResult<Inspected> {
        let Some(keepers) = release_step::inspection(
            self.local_keepers(), log_address::names(log, &self.db), log.owner == self.log_ref().owner,
        ) else {
            return Err(Cause::NotInScope);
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
        if step::local_head(self.holds_pool(&head), matches!(&head.value, Head::Ended { .. })) {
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
            Head::Open { genesis, .. } => Walk::At(Link::Opened(SegmentRef::new(genesis.clone()))),
            Head::Ended { cause: EndCause::Closed { last: Some(last), .. }, .. } =>
                Walk::At(Link::Opened(SegmentRef::new((**last).clone()))),
            Head::Ended { cause: EndCause::Lost { .. }, .. } => match self.lost_segment(head).await? {
                Some(lost) => Walk::At(Link::Opened(lost)),
                None => Walk::Ends { kept: true },
            },
            Head::Sealed { .. } | Head::Ended { .. } => match head.value.checkpoint() {
                Some(checkpoint) => self.own_checkpoint(checkpoint),
                None => Walk::Ends { kept: step::uncheckpointed(without_own_segment(&head.value)) },
            },
        })
    }

    /// A checkpoint of this database names the segment below it.
    fn own_checkpoint(&self, checkpoint: &Checkpoint) -> Walk {
        match step::checkpoint_route(checkpoint, log_address::names(&checkpoint.log_ref, &self.db)) {
            Some(own) => Walk::At(Link::named(own.genesis())),
            None => Walk::Ends { kept: false },
        }
    }

    /// Whether the key of the segment at `at` settles the walk, or none where an older segment has to.
    async fn link_kept(&self, at: &Link) -> Option<bool> {
        let (log, id) = match at {
            Link::Opened(segment) => (segment.log_ref(), segment.id),
            Link::Named { log_ref, id, .. } => (log_ref, *id),
        };
        match release_step::seen(self.log_key_state(log, id).await.is_tombstoned(), log.owner == self.log_ref().owner) {
            release_step::Seen::AllGone => Some(false),
            release_step::Seen::Kept => Some(true),
            release_step::Seen::Older => None,
        }
    }

    /// The link that the genesis at `at` names as its predecessor.
    async fn older_link(&self, at: Link) -> ReadResult<Walk> {
        let segment = match at {
            Link::Opened(segment) => segment,
            Link::Named { log_ref, id, members } => {
                let read = self.segments().genesis(&log_ref, id, &members).await.map(|segment| (segment.id.0, segment));
                match step::opened(id.0, read) {
                    step::Opening::Follow(segment) => segment,
                    step::Opening::Hold => return Ok(Walk::Ends { kept: true }),
                    step::Opening::Corrupted => return Err(Cause::Corrupted),
                }
            }
        };
        Ok(match &segment.genesis.predecessor {
            // A roll keeps its pool. Only a park, which leaves a checkpoint, comes before a move.
            Predecessor::Segment { id, members, .. } => {
                Walk::At(Link::Named { log_ref: segment.log_ref().clone(), id: *id, members: members.clone() })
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
            super::HeadAuthority::Scoped(heads) => heads.installed_keepers(&self.log_ref()).await,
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
        if !entry.db.same_database(&self.db) { return Err(crate::log_error(Cause::InvalidBasis)); }
        let Some(heads) = self.scoped_heads() else { return Err(crate::log_error(Cause::InvalidBasis)); };
        let Some(expected) = heads.withdraw_preparation(entry).await.map_err(crate::log_error)? else { return Ok(()) };
        if !self.trim_orphan(entry, logkeeper_contract::Lsn(0)).await? {
            return Err(crate::log_error(Cause::Busy));
        }
        let retired = self.confirm_tombstoned_segment_drop(entry.segment).await?.ok_or_else(|| crate::log_error(Cause::Busy))?;
        heads.close_preparation(entry, expected, &retired).await.map_err(crate::log_error)
    }

    /// Ask Logkeeper to judge an unused installation. A stale preparation
    /// that lost to admission must never fall through to a different proof.
    pub async fn retire_departing_orphan(
        &self, departure: &DepartingKeeper, receipt: &crate::KeeperJournaled<SegmentKeepers>,
        prefix: Option<&crate::release_evidence::RetiredParkedPrefix>,
    ) -> rtdb_value::error::Result<Option<super::RegionalSegmentDrop>> {
        let entry = receipt.roster();
        self.require_public_head().map_err(crate::log_error)?;
        if !departure.roster().names_the_same(entry) { return Err(crate::log_error(Cause::InvalidBasis)); }
        if !self.owns_keepers_of(entry) { return Err(crate::log_error(Cause::NotInScope)); }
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
        prefix: Option<&crate::release_evidence::RetiredParkedPrefix>,
    ) -> rtdb_value::error::Result<bool> {
        let entry = receipt.roster();
        if !departure.needs_walk() {
            let heads = self.scoped_heads().ok_or_else(|| crate::log_error(Cause::InvalidBasis))?;
            if heads.exclude_attempt(receipt).await.map_err(crate::log_error)?.is_none() { return Ok(false); }
        }
        let through = prefix.map_or(logkeeper_contract::Lsn(0), |receipt| receipt.checkpoint().through);
        self.trim_orphan(entry, through).await
    }

    async fn trim_orphan(
        &self, entry: &SegmentKeepers, through: logkeeper_contract::Lsn,
    ) -> rtdb_value::error::Result<bool> {
        let log = log_ref(&entry.db);
        let named = match logkeeper_contract::covering_checkpoint(
            self.head_reads().as_ref(), self.segments().as_ref(), &log, through, self.verifier.as_ref(),
        ).await {
            Ok(named) => named,
            Err(Cause::Needed { .. } | Cause::NotFound) => return Ok(false),
            Err(error) => return Err(crate::log_error(error)),
        };
        match self.view.maintenance.trim_through(&log, through, &named).await {
            Ok(trimmed) if trimmed.through == through && trimmed.retirement.log_ref.same_log(&log)
                && trimmed.verify(self.verifier.now(), None) => Ok(!trimmed.retirement.owes(entry.segment)),
            Ok(_) => Err(crate::log_error(Cause::Corrupted)),
            Err(logkeeper_contract::WriteFailure::Definite(Cause::Needed { .. })) => Ok(false),
            Err(error) => Err(crate::refusal::write_error(error)),
        }
    }

    /// Read one bounded page. A page of foreign entries can have a continuation.
    pub async fn departure_page(
        &self, after: Option<DepartureCursor>, limit: usize,
    ) -> ReadResult<(Vec<DepartingKeeper>, Option<DepartureCursor>)> {
        self.require_public_head()?;
        let heads = self.scoped_heads().ok_or(Cause::InvalidBasis)?;
        heads.departure_page(&self.log_ref(), after, limit).await
    }

    /// The final census checks the departing pool count under the same tag that
    /// advances the fence. A delayed installation loses its tag or keeps the hold.
    pub async fn fence_departure(&self) -> ReadResult<bool> {
        self.require_public_head()?;
        let heads = self.scoped_heads().ok_or(Cause::InvalidBasis)?;
        heads.installations_clear(&self.log_ref()).await
    }

    /// One bounded page from every pool after End. Start without a cursor
    /// to fence delayed registrations before reading the first page.
    pub async fn terminal_roster_page(
        &self, after: Option<DepartureCursor>,
    ) -> ReadResult<(Vec<SegmentKeepers>, Option<DepartureCursor>)> {
        self.require_public_head()?;
        match &self.view.registers {
            super::HeadAuthority::Scoped(heads) => heads.terminal_roster_page(&self.log_ref(), after).await,
            #[cfg(any(test, feature = "test-fixtures"))]
            super::HeadAuthority::UnregisteredFixture => Ok((Vec::new(), None)),
        }
    }

    /// One listed segment, or the complete fenced inventory after End. Reading never forgets an entry.
    pub async fn installed_for_handover(&self, only: Option<SegmentId>) -> ReadResult<Vec<SegmentKeepers>> {
        match &self.view.registers {
            super::HeadAuthority::Scoped(heads) => heads.installed_for_handover(&self.log_ref(), only).await,
            #[cfg(any(test, feature = "test-fixtures"))]
            super::HeadAuthority::UnregisteredFixture => Ok(Vec::new()),
        }
    }

    /// Forget at most 32 exact rosters durably accepted by the keeper journal. A crash before
    /// the tagged write leaves both copies and the ledger can repeat the handover.
    pub async fn hand_over_installed(&self, receipts: &[crate::KeeperJournaled<SegmentKeepers>]) -> ReadResult<()> {
        match &self.view.registers {
            super::HeadAuthority::Scoped(heads) => heads.hand_over_installed(&self.log_ref(), receipts).await,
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
            release_step::Ask::Mismatch => return Err(Cause::InvalidBasis),
            release_step::Ask::OtherPool => return Err(Cause::NotInScope),
        }
        let inspected = self.inspect_members(&log_ref(&kept.db), kept.segment, owed, kept.issued_by_ms).await?;
        Ok(Some(released_members(&inspected.owing, owed, self.db.cell.as_str(), recorded)))
    }

    /// Simulates an external release in tests that retire a key directly without RTDB's ledger.
    /// Require a final signed answer from at least one of the recorded stores.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn release_fixture(&self, segment: &SegmentRef) -> ReadResult<()> {
        let members = segment.members();
        let inspected = self.inspect_members(segment.log_ref(), segment.id, members, segment.genesis.issued_ms()).await?;
        if inspected.signed.is_empty() { return Err(Cause::Unreachable); }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{ClockBounds, DropState, KeeperId, StoreIncarnation, Zone};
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
    fn only_an_end_at_the_birth_has_no_local_chain() {
        assert!(ended_at_birth(0));
        assert!(!ended_at_birth(1));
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
    async fn destruction_settles_only_the_silent_original_store() {
        let first = Member { keeper: KeeperId(1), zone: Zone::new("z1").unwrap(), store: StoreIncarnation(1) };
        let other_store = Member { store: StoreIncarnation(2), ..first.clone() };
        let members = std::slice::from_ref(&first);
        let silent = [Owing { member: first.clone(), answered: false }];
        let answered = [Owing { member: first.clone(), answered: true }];
        let evidence = &[recorded("c", &first).await];
        assert!(!valid_requests(members, std::slice::from_ref(&other_store)));
        assert!(released_members(&silent, members, "other", evidence).is_empty());
        assert!(released_members(&silent, members, "c", &[recorded("c", &other_store).await]).is_empty());
        assert!(released_members(&answered, members, "c", evidence).is_empty());
        assert!(released_members(&silent, members, "c", evidence)[0].store_destroyed());
        assert!(!released_members(&[], members, "c", evidence)[0].store_destroyed());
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
