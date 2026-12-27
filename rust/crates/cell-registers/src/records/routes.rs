//! The cell-wide database slot orders changes to one database's route.
//! An exact durable intent connects that slot to a pool's journal.

use futures::{StreamExt, TryStreamExt, stream};
use rtdb_domain::pool::need::{PoolNeed, PoolWork};
use rtdb_store::removable_family;
use rtdb_register_schema::register::{RegisterKey, RegisterPrefix};
use rtdb_store::register::{CasOutcome, Cell, Db, Expected, Pool, Tagged};
use rtdb_value::error::{AfterApply, Anomaly, Result, behind_what_stands};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::standing::ReceiptKey;
use super::bounds_step::{follows_in_page, kept_from};
use super::{ControlFamily, ControlRecords, ForkDisposition, ForkPublication, HeldPoolSegments, LifecycleOutcome, RouteGeneration, RouteRecord, RouteStamp, Undecoded, damaged::{Indexed, indexed, told_apart}, move_claim::Place};

mod feed;
pub(crate) mod appender;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod phase_step;
use phase_step::Phase;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod routes_step;
use routes_step::{ForgetRouteAction, RetirePoolAction};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod routes_w33_step;
mod transition;

/// The newest route changes each pool keeps.
pub const ROUTE_JOURNAL_RETAINED: u64 = 1 << 20;
const ROUTE_PAGE_ENTRIES: usize = 32;
const APPEND_BUDGET: usize = 64;
const ROUTE_READS: usize = 32;
const SCAN_PAGE: usize = 256;

/// A position in one pool's route journal.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RoutePosition(pub u64);

impl RoutePosition {
    pub const ORIGIN: Self = Self(0);

    pub fn next(self) -> Self { Self(self.0.saturating_add(1)) }
}

/// The retry identity of a relocation. An operator route update has no lifecycle receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Relocation {
    Lifecycle(ReceiptKey),
    Balance(Uuid),
    DirectoryMove,
}

/// The first work that a retirement finds left in its pool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeftInPool {
    work: PoolWork,
    database: Option<Db>,
    /// The timer as its queue names it, for the log.
    timer: Option<String>,
    next_at_millis: Option<i64>,
}

impl LeftInPool {
    fn need(&self, draining: bool) -> PoolNeed {
        PoolNeed {
            work: self.work, database: self.database.map(|database| *database.0.as_bytes()),
            next_at_micros: self.next_at_millis.map(|at| at.saturating_mul(1_000)), draining,
        }
    }
}

#[derive(Debug)]
pub enum NamedMove {
    AtTarget(RouteRecord),
    Open(RouteRecord),
    Selected { source: RouteRecord, receipt: ReceiptKey },
}

pub enum MoveAdmission<'a> {
    Order { name: Option<&'a str> },
    Resume,
}

/// The exact source route and destination journal reservation of an admitted Move.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteMoveAdmission {
    pub(crate) source: RouteStamp,
    pub(crate) destination: Uuid,
}

/// A move that the route still holds and whose order has no recorded refusal: one of a lifecycle order, whose receipt says
/// who ordered it, or one of a pool class, whose work can name it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UnfinishedMove {
    pub source: RouteRecord,
    pub to: Pool,
    pub order: Relocation,
    /// The route names the destination already.
    pub published: bool,
}

/// One page of the route slots that [`ControlRecords::recover_moves_page`] read.
#[derive(Debug, Default)]
pub struct MoveRecoveryPage {
    /// Where the next page starts. `None` ends the scan.
    pub next: Option<String>,
    pub unfinished: Vec<UnfinishedMove>,
}

/// One page of a pool's fork dispositions that [`ControlRecords::open_attaches_page`] read.
#[derive(Debug, Default)]
pub struct AttachRecoveryPage {
    /// Where the next page starts. `None` ends the scan.
    pub next: Option<String>,
    /// Each fork whose attach was claimed and not published to its end, and what the claim binds.
    pub attaching: Vec<(Db, ForkPublication)>,
    /// Each fork whose attach is over for good and whose record still stands ([`ControlRecords::forget_ended_attach`]).
    pub ended: Vec<Db>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MoveReservation {
    Selected(RouteMoveAdmission),
    Lost,
}

impl RouteMoveAdmission {
    pub fn destination_generation(&self) -> RouteGeneration { self.source.generation.next() }

    pub fn destination(&self) -> Uuid { self.destination }
}

/// Durable authority carried by a peer move act.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum MoveAuthority {
    Route(RouteMoveAdmission),
    PreparedFork(ReceiptKey),
}

#[derive(Clone, Copy)]
pub enum MovePhase {
    Adopt,
    MarkSource,
}

/// Reopens a move's authority after callers capture the predecessor they will act on.
pub struct MoveGuard<'a> {
    pub(crate) records: &'a ControlRecords,
    pub(crate) cell: &'a Cell,
    pub(crate) database: Db,
    pub(crate) from: &'a Pool,
    pub(crate) to: &'a Pool,
    pub(crate) authority: &'a MoveAuthority,
    pub(crate) phase: MovePhase,
}

impl<'a> MoveGuard<'a> {
    pub fn new(
        records: &'a ControlRecords, cell: &'a Cell, database: Db, from: &'a Pool, to: &'a Pool,
        authority: &'a MoveAuthority, phase: MovePhase,
    ) -> Self {
        Self { records, cell, database, from, to, authority, phase }
    }

    pub fn database(&self) -> Db { self.database }

    pub fn source(&self) -> &'a Pool { self.from }

    pub fn destination(&self) -> &'a Pool { self.to }

    pub fn authority(&self) -> &'a MoveAuthority { self.authority }

    fn superseded(&self) -> Anomaly {
        Anomaly::from_code(
            crate::errors::MOVE_CONFLICT,
            format!("{}'s route no longer selects this move act", self.database),
        )
    }

    async fn check_fork_disposition(&self) -> Result<()> {
        let MoveAuthority::PreparedFork(owner) = self.authority else { return Ok(()) };
        let disposition = self.records.fork_disposition(self.from, self.database).await?;
        let holds = disposition.is_some_and(|record| {
            matches!(record.value, ForkDisposition::Attaching { binding } if &binding.owner == owner)
        });
        if !holds { return Err(self.superseded()); }
        Ok(())
    }

    fn fork_slot_authorized(&self, state: &RouteState) -> bool {
        let MoveAuthority::PreparedFork(_) = self.authority else { return false };
        let is_adopt = matches!(self.phase, MovePhase::Adopt);
        let (is_birth_reserved, is_routed, first_gen, pool_matches) = match state {
            RouteState::BirthReserved(destination) => (true, false, false, destination.pool() == self.to),
            RouteState::Routed(destination) => (
                false, true, destination.route.generation == RouteGeneration::FIRST, &destination.route.pool == self.to,
            ),
            _ => (false, false, false, false),
        };
        routes_step::move_guard_fork_authorized(is_adopt, is_birth_reserved, is_routed, first_gen, pool_matches)
    }

    fn route_slot_authorized(&self, state: &RouteState) -> bool {
        match (self.authority, self.phase, state) {
            (MoveAuthority::Route(proof), phase, RouteState::Moving { source, to, admission, .. }) => {
                let selected = match (phase, admission) {
                    (MovePhase::Adopt, Admission::DestinationAdmitted { reference }) => Some(*reference),
                    (MovePhase::MarkSource, Admission::Published { destination }) => Some(destination.admitted),
                    _ => None,
                };
                source.route.stamp() == proof.source && selected == Some(proof.destination)
                    && &source.route.pool == self.from && to == self.to
            }
            _ => self.fork_slot_authorized(state),
        }
    }

    pub async fn check(&self) -> Result<()> {
        self.check_fork_disposition().await?;
        let key = self.records.route_key(self.cell, self.database)?;
        let Some(slot) = self.records.routes().read(&key).await? else {
            return Err(self.superseded());
        };
        if slot.value.intent.is_some() || !self.route_slot_authorized(slot.value.state()) {
            return Err(self.superseded());
        }
        Ok(())
    }
}

/// A reference key is unique to one admission, including returning to a pool a route already left.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolReference {
    pool: Pool,
    admitted: Uuid,
}

impl RouteState {
    /// PublishBirth carries the reservation into the first route incarnation.
    /// A plain Claim or a move back to the same pool has a different admission.
    fn import_reference(&self) -> Option<PoolReference> {
        let (is_birth, is_routed, first_gen, same_admitted, candidate) = match self {
            Self::BirthReserved(reference) => (true, false, false, false, Some(reference.clone())),
            Self::Routed(placed) => (
                false, true, placed.route.generation == RouteGeneration::FIRST,
                placed.route.incarnation == placed.admitted, Some(placed.reference()),
            ),
            _ => (false, false, false, false, None),
        };
        routes_step::import_reference_admitted(is_birth, is_routed, first_gen, same_admitted)
            .then_some(candidate)
            .flatten()
    }
}

impl ControlRecords {
    pub async fn reserve_import(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<PoolReference> {
        self.transit_route(cell, db, None, |state| {
            if matches!(state, RouteState::Vacant) {
                return Ok(RouteStep::ReserveBirth { pool: pool.clone() });
            }
            state.import_reference().filter(|held| held.pool() == pool).map(RouteStep::Done).ok_or_else(|| conflict(db))
        }).await
    }

    /// The reservation of an import of `db` in `pool`, also once its route is published.
    pub async fn enrolled_import(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<Option<PoolReference>> {
        let slot = self.routes().read(&self.route_key(cell, db)?).await?;
        Ok(slot.and_then(|slot| slot.value.state().import_reference()).filter(|held| held.pool() == pool))
    }

    pub async fn import_enrolled(&self, cell: &Cell, db: Db, enrolled: &PoolReference) -> Result<bool> {
        let slot = self.routes().read(&self.route_key(cell, db)?).await?;
        Ok(slot.and_then(|slot| slot.value.state().import_reference()).as_ref() == Some(enrolled))
    }

    /// Whether the route of `db` is reserved and not published. Of a database with a birth record that is no fork, only an import
    /// that has not ended leaves it so.
    pub async fn birth_reserved(&self, cell: &Cell, db: Db) -> Result<bool> {
        let slot = self.routes().read(&self.route_key(cell, db)?).await?;
        Ok(slot.is_some_and(|slot| matches!(slot.value.state(), RouteState::BirthReserved(_))))
    }

    /// The reservation that an import holds for `db`, while its route is not published. The one that the attach of a fork made is no import's.
    pub async fn import_reservation(&self, cell: &Cell, db: Db) -> Result<Option<PoolReference>> {
        let slot = self.routes().read(&self.route_key(cell, db)?).await?;
        let Some(RouteState::BirthReserved(held)) = slot.map(|slot| slot.value.state().clone()) else { return Ok(None) };
        // A fork has its birth record and its claim before its attach reserves a route, so this read misses none.
        Ok(match self.named(cell, db).await? {
            Some(birth) if self.attaches(db, &birth.value).await? => None,
            _ => Some(held),
        })
    }

    /// Gives up exactly the reservation `held` of `db`. A later one and a published route stay.
    pub async fn release_reserved(&self, cell: &Cell, db: Db, held: &PoolReference) -> Result<()> {
        self.transit_route(cell, db, None, |state| Ok(match state {
            RouteState::BirthReserved(reference) if reference == held => RouteStep::Vacate,
            _ => RouteStep::Done(()),
        })).await
    }

    /// Re-evaluate the exact enrollment inside every journal retry, including after helping another intent.
    pub async fn publish_import(&self, cell: &Cell, db: Db, enrolled: &PoolReference) -> Result<()> {
        self.transit_route(cell, db, Some(enrolled.pool()), |state| {
            if state.import_reference().as_ref() != Some(enrolled) { return Err(conflict(db)); }
            Ok(match state {
                RouteState::BirthReserved(_) => RouteStep::PublishBirth,
                RouteState::Routed(_) => RouteStep::Done(()),
                _ => return Err(conflict(db)),
            })
        }).await
    }
}

impl PoolReference {
    pub fn pool(&self) -> &Pool { &self.pool }

    pub fn incarnation(&self) -> Uuid { self.admitted }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PlacedRoute {
    pub route: RouteRecord,
    pub(super) admitted: Uuid,
}

impl PlacedRoute {
    fn reference(&self) -> PoolReference {
        PoolReference { pool: self.route.pool.clone(), admitted: self.admitted }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Admission {
    SourceReserved,
    DestinationAdmitted { reference: Uuid },
    Published { destination: PlacedRoute },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum RouteState {
    Vacant,
    BirthReserved(PoolReference),
    Routed(PlacedRoute),
    Moving { source: PlacedRoute, to: Pool, relocation: Relocation, admission: Admission },
    Replacing { reference: PoolReference, database: Db },
}

impl RouteState {
    /// Where the route stands for the move `order` from `from` to `to`.
    pub(super) fn place(&self, from: &Pool, to: &Pool, order: &Relocation) -> Place {
        match self {
            Self::Vacant => Place::Absent,
            Self::BirthReserved(_) => Place::Unborn,
            Self::Routed(placed) => Place::At { generation: placed.route.generation.0, here: placed.route.pool == *from },
            Self::Moving { source, to: reserved, relocation, .. } => Place::Leaving {
                generation: source.route.generation.0, here: source.route.pool == *from, own: reserved == to && relocation == order,
            },
            Self::Replacing { .. } => Place::Replaced,
        }
    }

    pub(super) fn routed(&self) -> Option<&RouteRecord> {
        match self {
            Self::Routed(placed) | Self::Moving { admission: Admission::Published { destination: placed }, .. }
                => Some(&placed.route),
            Self::Moving { source, .. } => Some(&source.route),
            Self::Vacant | Self::BirthReserved(_) | Self::Replacing { .. } => None,
        }
    }

    fn phase(&self) -> Phase {
        match self {
            Self::Vacant => Phase::Vacant,
            Self::BirthReserved(_) => Phase::BirthReserved,
            Self::Routed(_) => Phase::Routed,
            Self::Replacing { .. } => Phase::Replacing,
            Self::Moving { admission: Admission::SourceReserved, .. } => Phase::MoveAsked,
            Self::Moving { admission: Admission::DestinationAdmitted { .. }, .. } => Phase::MoveAdmitted,
            Self::Moving { admission: Admission::Published { .. }, .. } => Phase::MovePublished,
        }
    }

    fn references(&self) -> [Option<PoolReference>; 2] {
        match self {
            Self::Vacant => [None, None],
            Self::BirthReserved(reference) => [Some(reference.clone()), None],
            Self::Routed(placed) => [Some(placed.reference()), None],
            Self::Replacing { reference, .. } => [Some(reference.clone()), None],
            Self::Moving { source, to, admission, .. } => {
                let destination = match admission {
                    Admission::SourceReserved => None,
                    Admission::Published { destination } => Some(destination.reference()),
                    Admission::DestinationAdmitted { reference } => {
                        Some(PoolReference { pool: to.clone(), admitted: *reference })
                    }
                };
                [Some(source.reference()), destination]
            }
        }
    }
}

/// A database has its last settled state and at most one journal write that any control caller can finish.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteSlot {
    state: RouteState,
    intent: Option<RouteIntent>,
    /// Source pools of published moves, retained independently of the journal's feed floor.
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    departed: std::collections::BTreeSet<Pool>,
}

impl RouteSlot {
    pub(super) fn state(&self) -> &RouteState { &self.state }
    pub(super) fn routed(&self) -> Option<&RouteRecord> { self.state.routed() }
    /// All pools that could have admitted an order for this database, while the
    /// requested pool serves it. An in-flight move cannot settle an absence.
    pub fn receipt_pools(&self, pool: &Pool) -> Option<(RouteStamp, std::collections::BTreeSet<Pool>)> {
        let RouteState::Routed(placed) = &self.state else { return None };
        if !routes_w33_step::settles_absence(self.intent.is_some(), &placed.route.pool == pool) { return None; }
        let mut pools = self.departed.clone();
        pools.insert(pool.clone());
        Some((placed.route.stamp(), pools))
    }

    /// Whether a published move took the database out of `pool`.
    pub(super) fn left(&self, pool: &Pool) -> bool { self.departed.contains(pool) }
}

/// Data shared by the indexed pool reference and the database slot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IndexedRoute {
    database: Db,
    admitted: Uuid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RouteIntent {
    nonce: Uuid,
    pool: Pool,
    write: transition::RouteWrite,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteChange {
    Claimed { pool: Pool },
    Moved { from: Pool, to: Pool },
    Gone { pool: Pool },
    MoveReserved { from: Pool, to: Pool },
    MoveAdmitted { from: Pool, to: Pool },
    MoveCancelled { from: Pool, to: Pool },
    MoveAborted { from: Pool, to: Pool },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteEvent {
    Route { database: Db, generation: RouteGeneration, change: RouteChange },
    PoolClosed { pool: Pool },
    PoolDraining { pool: Pool },
    BirthReserved { pool: Pool },
}

/// Settlement data is kept with the committed entry so a successor can finish either projection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RouteProjection {
    database: Db,
    intent: Uuid,
    state: RouteState,
    add: Option<PoolReference>,
    remove: Option<PoolReference>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteEntry {
    pub position: RoutePosition,
    pub event: RouteEvent,
    projection: Option<RouteProjection>,
}

/// One bounds CAS accepts this nonempty sequence. Its last position is its archive key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteJournalPage {
    first: RouteEntry,
    following: Vec<RouteEntry>,
}

impl RouteJournalPage {
    fn new(first: RouteEntry, following: Vec<RouteEntry>) -> Self { Self { first, following } }

    fn tip(&self) -> RoutePosition { self.following.last().unwrap_or(&self.first).position }

    fn entries(&self) -> impl Iterator<Item = &RouteEntry> {
        std::iter::once(&self.first).chain(&self.following)
    }

    fn into_entries(self) -> impl Iterator<Item = RouteEntry> {
        std::iter::once(self.first).chain(self.following)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosedRoutePool {
    pub pool: Pool,
    pub position: RoutePosition,
}

/// The permanent CAS key at route-journal-bounds/<cell>/<pool>/bounds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteJournalBounds {
    pub floor: RoutePosition,
    pub page: RouteJournalPage,
    pub tenure: Option<Uuid>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RouteChanges {
    Page(Vec<RouteEntry>),
    Expired { floor: RoutePosition },
    Ahead { tip: RoutePosition },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteSnapshot {
    pub position: RoutePosition,
    pub routes: Vec<RouteRecord>,
    /// The databases of this page whose place is not known, because their route does not decode.
    pub unread: Vec<UnreadRoute>,
    pub closed_pools: Vec<ClosedRoutePool>,
    pub draining_pools: Vec<ClosedRoutePool>,
    pub after: Option<String>,
}

/// A database that the index of a pool names and whose route does not decode. It may be placed in the pool or not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnreadRoute {
    pub database: Db,
    pub why: Undecoded,
}

pub(super) enum RouteStep<T> {
    Done(T),
    Claim { pool: Pool },
    ReserveBirth { pool: Pool },
    KeepBirth { pool: Pool },
    PublishBirth,
    Replace { database: Db },
    Reserve { to: Pool, relocation: Relocation, name: Option<String> },
    Admit,
    AbortAdmitted,
    Finish,
    Vacate,
}

pub(super) fn conflict(subject: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT, format!("{subject}'s route is contended; retry"))
}

fn unavailable(detail: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::ROUTE, detail)
}

impl ControlRecords {
    pub async fn has_move_from(&self, cell: &Cell, pool: &Pool, database: Db) -> Result<bool> {
        let slot = self.routes().read(&self.route_key(cell, database)?).await?;
        Ok(slot.is_some_and(|slot| slot.value.left(pool)))
    }

    /// An admitted move holds source claims while the destination stages them, and holds destination claims until publication.
    pub async fn holds_incoming_dues(&self, cell: &Cell, pool: &Pool, database: Db) -> Result<bool> {
        let slot = self.routes().read(&self.route_key(cell, database)?).await?;
        let Some(slot) = slot else { return Ok(false) };
        let (is_birth, is_admitted, is_managed, dest_matches, src_matches) = match slot.value.state {
            RouteState::Moving { source, to, relocation, admission } => (
                false,
                matches!(admission, Admission::DestinationAdmitted { .. }),
                matches!(relocation, Relocation::Lifecycle(_) | Relocation::Balance(_)),
                to == *pool,
                source.route.pool == *pool,
            ),
            RouteState::BirthReserved(destination) => (true, false, false, destination.pool == *pool, false),
            _ => (false, false, false, false, false),
        };
        Ok(routes_step::holds_incoming_dues_decision(is_birth, is_admitted, is_managed, dest_matches, src_matches))
    }

    fn route_page_key(&self, cell: &Cell, pool: &Pool, position: RoutePosition) -> Result<RegisterKey> {
        ControlFamily::RouteJournal.key(cell.as_str(), &[pool.as_str(), &format!("{:020}", position.0)])
    }

    pub fn route_bounds_key(&self, cell: &Cell, pool: &Pool) -> Result<RegisterKey> {
        ControlFamily::RouteJournalBounds.key(cell.as_str(), &[pool.as_str(), "bounds"])
    }

    fn route_journal_prefix(&self, cell: &Cell, pool: &Pool) -> Result<RegisterPrefix> {
        ControlFamily::RouteJournal.prefix(cell.as_str(), &[pool.as_str()])
    }

    fn route_page_tip(key: &str) -> Result<RoutePosition> {
        key.rsplit('/')
            .next()
            .and_then(|segment| segment.parse::<u64>().ok())
            .map(RoutePosition)
            .ok_or_else(|| unavailable(format!("route journal key {key} names no position")))
    }

    pub(super) async fn listed<T: serde::de::DeserializeOwned>(&self, family: ControlFamily, key: &str) -> Result<Option<T>> {
        match self.store.get_tagged(key).await? {
            Some((bytes, _)) => Ok(Some(rtdb_store::register::decode_envelope(family.declaration().format(), &bytes)?)),
            None => Ok(None),
        }
    }

    pub async fn route_bounds(&self, cell: &Cell, pool: &Pool) -> Result<Option<RouteJournalBounds>> {
        Ok(self.route_journal_bounds().read(&self.route_bounds_key(cell, pool)?).await?.map(|bounds| bounds.value))
    }

    #[cfg(test)]
    pub async fn route_tip(&self, cell: &Cell, pool: &Pool) -> Result<RoutePosition> {
        Ok(self.route_bounds(cell, pool).await?.map_or(RoutePosition::ORIGIN, |bounds| bounds.page.tip()))
    }

    /// The partition's exact CAS observation is returned after helping its last accepted page settle.
    async fn settled_route_tip(&self, cell: &Cell, pool: &Pool) -> Result<Option<Tagged<RouteJournalBounds>>> {
        let observed = self.route_journal_bounds().read(&self.route_bounds_key(cell, pool)?).await?;
        if let Some(bounds) = &observed {
            self.project_route_page(cell, pool, &bounds.value.page).await?;
        }
        Ok(observed)
    }

    async fn project_route_page(&self, cell: &Cell, pool: &Pool, page: &RouteJournalPage) -> Result<()> {
        let key = self.route_page_key(cell, pool, page.tip())?;
        if self.route_journal().read(&key).await?.is_none() {
            for entry in page.entries() {
                self.settle_route_entry(cell, entry).await?;
            }
            let bounds = self.route_bounds(cell, pool).await?;
            if bounds.is_some_and(|bounds| bounds.floor <= page.tip()) {
                let _ = self.route_journal().create(&key, page).await?;
            }
        }
        Ok(())
    }

    async fn settle_route_projection(&self, cell: &Cell, projection: &RouteProjection) -> Result<()> {
        let key = self.route_key(cell, projection.database)?;
        if let Some(slot) = self.routes().read(&key).await?
            && slot.value.intent.as_ref().is_some_and(|intent| intent.nonce == projection.intent)
        {
            if let Some(reference) = &projection.add {
                let indexed = IndexedRoute { database: projection.database, admitted: reference.admitted };
                let key = self.pool_reference_key(cell, projection.database, reference)?;
                self.pool_references().create(&key, &indexed).await?;
            }
            self.clear_route_intent(&slot, projection.state.clone()).await?;
        }
        if let Some(reference) = &projection.remove {
            let key = self.pool_reference_key(cell, projection.database, reference)?;
            self.pool_references().delete(&key).await?;
        }
        Ok(())
    }

    async fn settle_route_entry(&self, cell: &Cell, entry: &RouteEntry) -> Result<()> {
        match &entry.event {
            RouteEvent::PoolClosed { pool } => {
                let closed = ClosedRoutePool { pool: pool.clone(), position: entry.position };
                self.route_pool_closures().create(&self.route_pool_closure_key(cell, pool)?, &closed).await?;
            }
            RouteEvent::PoolDraining { pool } => {
                let closed = ClosedRoutePool { pool: pool.clone(), position: entry.position };
                self.route_pool_drains().create(&self.route_pool_drain_key(cell, pool)?, &closed).await?;
            }
            RouteEvent::Route { .. } | RouteEvent::BirthReserved { .. } => {
                let projection = entry.projection.as_ref().ok_or_else(|| unavailable("Route entry has no projection"))?;
                self.settle_route_projection(cell, projection).await?;
            }
        }
        Ok(())
    }

    /// Deletes a slot as it was read. Where another writer changed it since, that writer settles it.
    async fn delete_route_slot(&self, slot: &Tagged<RouteSlot>) -> Result<()> {
        let _ = self.routes().delete_tagged(&slot.tag).await?;
        Ok(())
    }

    async fn clear_route_intent(&self, slot: &Tagged<RouteSlot>, state: RouteState) -> Result<()> {
        if state == RouteState::Vacant {
            self.delete_route_slot(slot).await?;
        } else {
            let mut departed = slot.value.departed.clone();
            // Directory moves publish directly into Routed. A lifecycle or balancing
            // move retains the source until the marker is complete.
            if let RouteState::Moving { source, admission: Admission::DestinationAdmitted { .. }, .. } = slot.value.state()
                && let Some(destination) = state.routed()
                && source.route.pool != destination.pool
            {
                departed.insert(source.route.pool.clone());
            }
            let _ = self.routes().cas(Expected::held(&slot.tag), &RouteSlot { state, intent: None, departed }).await?;
        }
        Ok(())
    }

    async fn append_route_page(
        &self, cell: &Cell, pool: &Pool, observed: Option<&Tagged<RouteJournalBounds>>, page: RouteJournalPage,
        tenure: Option<Uuid>,
    ) -> Result<bool> {
        if observed.is_some_and(|bounds| bounds.value.tenure != tenure) {
            return Err(appender::tenure_moved(pool));
        }
        let first = next_position(observed)?.0;
        if page.following.len() >= ROUTE_PAGE_ENTRIES
            || page.entries().enumerate().any(|(index, entry)| !follows_in_page(first, index as u64, entry.position.0))
        {
            return Err(unavailable("Route journal page is oversized or has nonconsecutive positions"));
        }
        let floor = RoutePosition(kept_from(page.tip().0, ROUTE_JOURNAL_RETAINED - 1));
        let next = RouteJournalBounds { floor, page, tenure };
        let key = self.route_bounds_key(cell, pool)?;
        let expected = Expected::at(&key, observed.map(|bounds| &bounds.tag))?;
        match self.route_journal_bounds().cas(expected, &next).await? {
            CasOutcome::Conflict => Ok(false),
            CasOutcome::Applied(_) => {
                self.settle_applied_route_page(cell, pool, &next.page, floor).await?;
                Ok(true)
            }
        }
    }

    async fn settle_applied_route_page(
        &self, cell: &Cell, pool: &Pool, page: &RouteJournalPage, floor: RoutePosition,
    ) -> Result<()> {
        if !routes_step::route_page_within_budget(page.following.len(), ROUTE_PAGE_ENTRIES, true) {
            return Err(unavailable("Route journal page is oversized"));
        }
        // The page stands from here, and the next reader of its tip settles it.
        let settled: AfterApply<()> = async {
            self.project_route_page(cell, pool, page).await?;
            if routes_step::should_trim_journal(floor.0) {
                self.trim_route_journal(cell, pool, floor).await?;
            }
            Ok(())
        }.await;
        settled?;
        Ok(())
    }

    fn route_pool_closure_key(&self, cell: &Cell, pool: &Pool) -> Result<RegisterKey> {
        ControlFamily::RoutePoolClosure.key(cell.as_str(), &[pool.as_str()])
    }

    fn route_pool_drain_key(&self, cell: &Cell, pool: &Pool) -> Result<RegisterKey> {
        ControlFamily::RoutePoolDrain.key(cell.as_str(), &[pool.as_str()])
    }

    fn route_pool_drains(&self) -> rtdb_store::register::Register<ClosedRoutePool> {
        self.store.family(ControlFamily::RoutePoolDrain.declaration())
    }

    pub async fn route_pool_retired(&self, cell: &Cell, pool: &Pool) -> Result<Option<ClosedRoutePool>> {
        Ok(self.route_pool_closures().read(&self.route_pool_closure_key(cell, pool)?).await?.map(|record| record.value))
    }

    pub async fn route_pool_draining(&self, cell: &Cell, pool: &Pool) -> Result<Option<ClosedRoutePool>> {
        Ok(self.route_pool_drains().read(&self.route_pool_drain_key(cell, pool)?).await?.map(|record| record.value))
    }

    fn pool_reference_prefix(&self, cell: &Cell, pool: &Pool) -> Result<RegisterPrefix> {
        ControlFamily::RoutePoolReference.prefix(cell.as_str(), &[pool.as_str()])
    }

    fn pool_reference_key(&self, cell: &Cell, database: Db, reference: &PoolReference) -> Result<RegisterKey> {
        ControlFamily::RoutePoolReference.key(cell.as_str(), &[reference.pool.as_str(), &database.to_string(), &reference.admitted.to_string()])
    }

    fn pool_references(&self) -> rtdb_store::register::RemovableRegister<IndexedRoute> {
        self.store.removable(removable_family!(ControlFamily::RoutePoolReference.declaration()))
    }

    pub async fn require_open_route_pool(&self, cell: &Cell, pool: &Pool) -> Result<()> {
        if !self.route_pool_open(cell, pool).await? {
            return Err(Anomaly::from_code(crate::errors::POOL_CLOSED, format!("Pool {pool} is closed")));
        }
        Ok(())
    }

    async fn route_pool_open(&self, cell: &Cell, pool: &Pool) -> Result<bool> {
        let is_draining = self.route_pool_draining(cell, pool).await?.is_some();
        let is_retired = self.route_pool_retired(cell, pool).await?.is_some();
        Ok(routes_step::route_pool_is_open(is_draining, is_retired))
    }

    pub async fn drain_route_pool(&self, cell: &Cell, pool: &Pool) -> Result<appender::JournalReply> {
        if let Some(appender) = &self.route_appender {
            return appender.drain(pool).await;
        }
        for _ in 0..APPEND_BUDGET {
            let observed = self.settled_route_tip(cell, pool).await?;
            if let Some(reply) = self.drain_route_pool_at(cell, pool, observed.as_ref(), None).await? {
                return Ok(reply);
            }
        }
        Err(conflict(pool))
    }

    async fn drain_route_pool_at(
        &self, cell: &Cell, pool: &Pool, observed: Option<&Tagged<RouteJournalBounds>>, tenure: Option<Uuid>,
    ) -> Result<Option<appender::JournalReply>> {
        let retired = self.route_pool_retired(cell, pool).await?;
        let draining = match &retired {
            Some(_) => None,
            None => self.route_pool_draining(cell, pool).await?,
        };
        match routes_step::retire_pool_action(retired.is_some(), false, draining.is_some()) {
            RetirePoolAction::AlreadyClosed => return Ok(retired.map(|r| appender::JournalReply::Retired(r.position))),
            RetirePoolAction::ClosePool => return Ok(draining.map(|d| appender::JournalReply::Draining(d.position))),
            RetirePoolAction::StartDrain | RetirePoolAction::RefuseNotEmpty => {}
        }
        let position = next_position(observed)?;
        let entry = RouteEntry { position, event: RouteEvent::PoolDraining { pool: pool.clone() }, projection: None };
        let page = RouteJournalPage::new(entry, Vec::new());
        if self.append_route_page(cell, pool, observed, page, tenure).await? {
            return Ok(Some(appender::JournalReply::Draining(position)));
        }
        Ok(None)
    }

    pub async fn retire_route_pool(&self, cell: &Cell, pool: &Pool) -> Result<RoutePosition> {
        if let Some(appender) = &self.route_appender {
            return appender.retire(pool).await;
        }
        let mut drained = false;
        let retired = async {
            for _ in 0..APPEND_BUDGET {
                let observed = self.settled_route_tip(cell, pool).await?;
                if let Some(position) = self.retire_route_pool_at(cell, pool, observed.as_ref(), None, &mut drained).await? {
                    return Ok(position);
                }
            }
            Err(conflict(pool.as_str()))
        }.await;
        behind_what_stands(drained, retired)
    }

    /// A pool closes only once no route names it. An admitted move names its destination until the route releases it, and that
    /// needs the publication or the source's own refusal, which no adopted head can give. So no pool closes over a head that a
    /// move brought there and that its route does not follow. Nor does it close over the other work that only a node of this
    /// pool does ([`Self::pool_still_needed`]).
    ///
    /// The pool drains before the scan that lets it close. A fork's preparation and its attach write their own record first and
    /// read the drain after it, so either the scan finds the record or its writer finds the drain and gives up. A pool that
    /// the first scan finds in use is refused and stays open. One that is taken into use between the two scans is refused and
    /// stays draining. `drained` is set once this call has begun the drain, and whatever fails after that is told behind it.
    async fn retire_route_pool_at(
        &self, cell: &Cell, pool: &Pool, observed: Option<&Tagged<RouteJournalBounds>>, tenure: Option<Uuid>, drained: &mut bool,
    ) -> Result<Option<RoutePosition>> {
        let key = self.route_pool_closure_key(cell, pool)?;
        if let Some(closed) = self.route_pool_closures().read(&key).await? {
            return Ok(Some(closed.value.position));
        }
        let draining = self.route_pool_draining(cell, pool).await?.is_some();
        if let Some(left) = self.pool_still_needed(cell, pool).await? {
            tracing::warn!(pool = pool.as_str(), ?left, draining, "A pool cannot retire yet. A draining pool takes nothing new and cannot be opened again");
            return Err(left.need(draining).on(Anomaly::from_code(crate::errors::POOL_NOT_EMPTY, "A node of the pool still has work to do")));
        }
        if !draining {
            *drained |= self.drain_route_pool_at(cell, pool, observed, tenure).await?.is_some();
            return Ok(None);
        }
        let position = next_position(observed)?;
        let entry = RouteEntry { position, event: RouteEvent::PoolClosed { pool: pool.clone() }, projection: None };
        let page = RouteJournalPage::new(entry, Vec::new());
        if self.append_route_page(cell, pool, observed, page, tenure).await? {
            return Ok(Some(position));
        }
        Ok(None)
    }

    /// What a node of `pool` still has to do, if anything. Each kind of work is read before the kinds that it can turn into, so
    /// none is missed on its way. A timer turns into the claim of an attach only under a pool that does not drain
    /// ([`Self::name_attach`]), and an attach into a route only with an entry in the journal that the closure compares against.
    pub async fn pool_still_needed(&self, cell: &Cell, pool: &Pool) -> Result<Option<LeftInPool>> {
        let left = |work, database| Some(LeftInPool { work, database, timer: None, next_at_millis: None });
        if let Some(database) = self.route_in_pool(cell, pool).await? { return Ok(left(PoolWork::Route, Some(database))); }
        if let Some(child) = self.attach_in_pool(pool).await? { return Ok(left(PoolWork::Attach, Some(child))); }
        if let Some(timer) = self.armed_timer(pool).await? { return Ok(Some(timer)); }
        // A moving database's hold was written while its route still named the pool, so this read, which follows the
        // empty route index, sees it.
        if self.pool_holds_segments(pool).await? {
            return Ok(left(PoolWork::Segments, self.held_pool_segments(pool, None, 1).await?.0.first().map(HeldPoolSegments::database)));
        }
        Ok(None)
    }

    /// A timer that is armed in `pool`, with its next time where the queue shows one. Each timer names a database, and only a
    /// node of `pool` fires it: the expiry of a prepared fork, the disposal that the expiry orders, and the deletions that a
    /// dropped database still owes. The pool has no timer of its own. None is excepted, although the disposal of a dropped
    /// database has no bound: it waits for a legal hold and for the last fork that still reads a file, and no other pool
    /// takes it over. Without a node here the data would stay for good.
    async fn armed_timer(&self, pool: &Pool) -> Result<Option<LeftInPool>> {
        let armed = ControlFamily::DueItemState.prefix(pool.as_str(), &[])?;
        let Some(first) = self.store.list(armed.as_str(), None, 1).await?.into_items().pop() else { return Ok(None) };
        let queue = ControlFamily::DueTimeIndex.prefix(pool.as_str(), &[])?;
        let queued = self.store.list(queue.as_str(), None, 1).await?.into_items().pop();
        // `<bucket>/<time>/<kind>/<id>/<generation>`
        let named = queued.as_deref().and_then(|key| key.strip_prefix(queue.as_str())).and_then(|key| {
            let parts: Vec<_> = key.split('/').collect();
            let [_, at, kind, id, _] = parts.as_slice() else { return None };
            Some((format!("{kind}/{id}"), at.parse::<i64>().ok()?))
        });
        let (timer, next_at_millis) = match named {
            Some((timer, at)) => (timer, Some(at)),
            None => (first.strip_prefix(armed.as_str()).unwrap_or(&first).to_owned(), None),
        };
        // A follow-up of an erase is armed as `<database>.<follow-up>`.
        let database = timer.rsplit('/').next().and_then(|id| id.split('.').next())
            .and_then(rtdb_value::ordered_hex::parse_simple_uuid).map(Db);
        Ok(Some(LeftInPool { work: PoolWork::Timer, database, timer: Some(timer), next_at_millis }))
    }

    /// The database that `key` of the pool's index names, and what its route says of the reference. The key alone names the
    /// reference, and the route alone says whether it holds.
    async fn indexed_route(&self, cell: &Cell, pool: &Pool, key: &str) -> Result<(Db, Indexed<RouteSlot, Undecoded>)> {
        let (database, reference) = self.indexed_reference(cell, pool, key)?;
        let slot = self.routes().read(&self.route_key(cell, database)?).await
            .map(|slot| slot.map(|slot| Some(slot.value).filter(|slot| slot.state.references().contains(&Some(reference)))));
        Ok((database, match indexed(told_apart(slot)?) {
            Indexed::Held(slot) => Indexed::Held(slot),
            Indexed::Elsewhere => Indexed::Elsewhere,
            Indexed::Unknown((why, _)) => Indexed::Unknown(why),
        }))
    }

    /// What `key` of the pool's index names. A key that names no database cannot be told to anybody, so it is an error.
    fn indexed_reference(&self, cell: &Cell, pool: &Pool, key: &str) -> Result<(Db, PoolReference)> {
        let named = key.strip_prefix(self.pool_reference_prefix(cell, pool)?.as_str()).and_then(|rest| rest.split_once('/'))
            .and_then(|(database, admitted)| Some((Db(Uuid::parse_str(database).ok()?), Uuid::parse_str(admitted).ok()?)));
        if let Some((database, admitted)) = named {
            let reference = PoolReference { pool: pool.clone(), admitted };
            if self.pool_reference_key(cell, database, &reference)?.as_str() == key { return Ok((database, reference)); }
        }
        Err(unavailable(format!("route index key {key} names no database")))
    }

    /// Candidate databases for parked maintenance. A reference can precede
    /// its route or outlive it. Only the log can establish eligibility.
    pub async fn pool_reference_page(
        &self, cell: &Cell, pool: &Pool, after: Option<&rtdb_blob::ListContinuation>, limit: usize,
    ) -> Result<(Vec<Db>, Option<rtdb_blob::ListContinuation>)> {
        let prefix = self.pool_reference_prefix(cell, pool)?;
        let (tags, next) = self.store.scan_page(prefix.as_str(), after, limit).await?;
        let mut databases = Vec::new();
        for tag in tags {
            match self.indexed_reference(cell, pool, tag.key()) {
                Ok((db, _)) if !databases.contains(&db) => databases.push(db),
                Ok(_) => {}
                Err(error) => tracing::error!(target: "rtdb::incident", %pool, code = %error.code,
                    "Skipping malformed pool reference during parked maintenance"),
            }
        }
        Ok((databases, next))
    }

    /// A database whose route names `pool`, or may name it because it does not decode, if there is one.
    pub async fn route_in_pool(&self, cell: &Cell, pool: &Pool) -> Result<Option<Db>> {
        let prefix = self.pool_reference_prefix(cell, pool)?;
        let mut after = None;
        loop {
            let page = self.store.list(prefix.as_str(), after.as_deref(), SCAN_PAGE).await?;
            after = page.resume().cloned();
            let mut slots = stream::iter(page.into_items()).map(|key| async move {
                self.indexed_route(cell, pool, &key).await
            }).buffered(ROUTE_READS);
            while let Some(slot) = slots.try_next().await? {
                match slot {
                    (database, Indexed::Held(_) | Indexed::Unknown(_)) => return Ok(Some(database)),
                    (_, Indexed::Elsewhere) => {}
                }
            }
            if after.is_none() { return Ok(None); }
        }
    }

    /// Releases admitted lifecycle Moves whose original receipts have already recorded a loss and balance moves that wait
    /// for a pool that closed, and answers the other Moves of an order or of a class that have not left their route slot.
    pub async fn recover_moves_page(&self, cell: &Cell, after: Option<&str>) -> Result<MoveRecoveryPage> {
        let prefix = ControlFamily::Route.prefix(cell.as_str(), &[])?;
        let listed = self.store.list(prefix.as_str(), after, SCAN_PAGE).await?;
        let next = listed.resume().cloned();
        let unfinished = stream::iter(listed.into_items()).map(|key| async move {
            self.recover_refused_move(cell, &key).await.unwrap_or_else(|error| {
                tracing::warn!(code = %error.code, "Could not recover a Move");
                None
            })
        }).buffer_unordered(ROUTE_READS).filter_map(std::future::ready).collect().await;
        Ok(MoveRecoveryPage { next, unfinished })
    }

    async fn recover_refused_move(&self, cell: &Cell, key: &str) -> Result<Option<UnfinishedMove>> {
        let Some(slot) = self.listed::<RouteSlot>(ControlFamily::Route, key).await? else { return Ok(None) };
        let RouteState::Moving { source, to, relocation, admission } = slot.state() else { return Ok(None) };
        if self.route_key(cell, source.route.database)?.as_str() != key { return Err(unavailable("Route slot names another database")); }
        let unfinished = UnfinishedMove {
            source: source.route.clone(), to: to.clone(), order: relocation.clone(),
            published: matches!(admission, Admission::Published { .. }),
        };
        self.recover_held_move(cell, relocation, admission, unfinished).await
    }

    /// Recovers a Move by what ordered it. A balance move is resumed by its class, and only a closed destination cancels it here.
    async fn recover_held_move(
        &self, cell: &Cell, relocation: &Relocation, admission: &Admission, unfinished: UnfinishedMove,
    ) -> Result<Option<UnfinishedMove>> {
        let (db, to) = (unfinished.source.database, &unfinished.to);
        let retry = match relocation {
            Relocation::Lifecycle(retry) => retry,
            Relocation::Balance(_) => {
                if matches!(admission, Admission::SourceReserved) && !self.route_pool_open(cell, to).await? {
                    self.cancel_closed_reservation(cell, db, relocation).await?;
                    return Ok(None);
                }
                return Ok(Some(unfinished));
            }
            Relocation::DirectoryMove => return Ok(None),
        };
        self.recover_ordered_move(cell, retry, admission, unfinished).await
    }

    /// Releases an admitted Move of an order whose receipt records that it was refused.
    async fn recover_ordered_move(
        &self, cell: &Cell, retry: &ReceiptKey, admission: &Admission, unfinished: UnfinishedMove,
    ) -> Result<Option<UnfinishedMove>> {
        let (db, from) = (unfinished.source.database, &unfinished.source.pool);
        let receipt = self.receipt_key(from, retry)?;
        if matches!(admission, Admission::DestinationAdmitted { .. }) && self.receipts().read(&receipt).await?.is_some_and(|record| {
            record.value.planned == Some(db) && matches!(record.value.outcome,
                Some(LifecycleOutcome::Refused { code, .. }) if code == crate::errors::MOVE_CONFLICT.name)
        }) {
            self.abort_admitted_move(cell, db, from, &Relocation::Lifecycle(retry.clone())).await?;
            return Ok(None);
        }
        Ok(Some(unfinished))
    }

    /// Answers the forks of the preparation pool `pool` whose attach has not ended. The claim binds everything that the attach
    /// needs, so each of them can be finished without its caller.
    pub async fn open_attaches_page(&self, pool: &Pool, after: Option<&str>) -> Result<AttachRecoveryPage> {
        let prefix = ControlFamily::ForkDisposition.prefix(pool.as_str(), &[])?;
        let listed = self.store.list(prefix.as_str(), after, SCAN_PAGE).await?;
        let next = listed.resume().cloned();
        let mut page = AttachRecoveryPage { next, ..AttachRecoveryPage::default() };
        let mut found = stream::iter(listed.into_items()).map(|key| async move {
            self.unsettled_attach(pool, &key).await.unwrap_or_else(|error| {
                tracing::warn!(code = %error.code, "Could not read a fork disposition");
                None
            })
        }).buffer_unordered(ROUTE_READS).filter_map(std::future::ready);
        while let Some((child, attach)) = found.next().await {
            match attach {
                Some(binding) => page.attaching.push((child, binding)),
                None => page.ended.push(child),
            }
        }
        Ok(page)
    }

    /// A fork that was prepared in `pool` and whose attach is open, or ended without being forgotten yet: what was
    /// reserved for it late is found by its record alone.
    async fn attach_in_pool(&self, pool: &Pool) -> Result<Option<Db>> {
        let prefix = ControlFamily::ForkDisposition.prefix(pool.as_str(), &[])?;
        let mut after = None;
        loop {
            let page = self.store.list(prefix.as_str(), after.as_deref(), SCAN_PAGE).await?;
            after = page.resume().cloned();
            let mut found = stream::iter(page.into_items()).map(|key| async move { self.unsettled_attach(pool, &key).await }).buffered(ROUTE_READS);
            while let Some(found) = found.try_next().await? {
                if let Some((child, _)) = found { return Ok(Some(child)); }
            }
            if after.is_none() { return Ok(None); }
        }
    }

    /// The fork that `key` names with what its open attach binds, or with nothing if the attach ended.
    async fn unsettled_attach(&self, pool: &Pool, key: &str) -> Result<Option<(Db, Option<ForkPublication>)>> {
        let attach = match self.listed::<ForkDisposition>(ControlFamily::ForkDisposition, key).await? {
            Some(ForkDisposition::Claimed { binding } | ForkDisposition::Attaching { binding }) => Some(binding),
            Some(ForkDisposition::Ended { .. }) => None,
            _ => return Ok(None),
        };
        let child = key.rsplit('/').next().and_then(rtdb_value::ordered_hex::parse_simple_uuid).map(Db)
            .ok_or_else(|| unavailable("Fork disposition key names no database"))?;
        if self.fork_disposition_key(pool, child)?.as_str() != key {
            return Err(unavailable("Fork disposition key names another database"));
        }
        Ok(Some((child, attach)))
    }

    /// Gives the source back to its pool. The class's work resumes every other balance move, but its holder drops the work once
    /// the destination has closed and no reservation shows, and a reservation that an earlier holder had already sent can land
    /// after that. A closed pool never opens again, so the order can only be cancelled, by whoever finds it.
    async fn cancel_closed_reservation(&self, cell: &Cell, db: Db, order: &Relocation) -> Result<()> {
        self.transit_route(cell, db, None, |state| Ok(match state {
            RouteState::Moving { relocation: held, admission: Admission::SourceReserved, .. } if held == order => RouteStep::Admit,
            _ => RouteStep::Done(()),
        })).await
    }

    async fn trim_route_journal(&self, cell: &Cell, pool: &Pool, floor: RoutePosition) -> Result<()> {
        let prefix = self.route_journal_prefix(cell, pool)?;
        for key in self.store.list(prefix.as_str(), None, ROUTE_PAGE_ENTRIES).await?.into_items() {
            if Self::route_page_tip(&key)? >= floor {
                break;
            }
            self.store.delete(&removable_family!(ControlFamily::RouteJournal.declaration()).removable_key(&key)?).await?;
        }
        Ok(())
    }

    /// Releases the source reference after its terminal name has been marked moved.
    pub async fn release_route_move(&self, cell: &Cell, from: &Pool, database: Db, relocation: &Relocation) -> Result<()> {
        let key = self.route_key(cell, database)?;
        let Some(slot) = self.routes().read(&key).await? else { return Ok(()) };
        let RouteState::Moving {
            source, relocation: owner, admission: Admission::Published { destination }, ..
        } = &slot.value.state else { return Ok(()) };
        if routes_step::release_route_move_matches(source.route.pool == *from, owner == relocation) {
            let reference = self.pool_reference_key(cell, database, &source.reference())?;
            // Only marker completion removes this token. A later admission has its own token.
            self.pool_references().delete(&reference).await?;
            self.clear_route_intent(&slot, RouteState::Routed(destination.clone())).await?;
        }
        Ok(())
    }

    pub async fn forget_route(&self, cell: &Cell, pool: &Pool, database: Db, stamp: RouteStamp) -> Result<()> {
        self.transit_route(cell, database, Some(pool), |current| {
            let (is_routed, is_moving, pool_matches, stamp_matches) = match current {
                RouteState::Routed(placed) => (true, false, placed.route.pool == *pool, placed.route.stamp() == stamp),
                RouteState::Moving { .. } => (false, true, false, current.routed().is_some_and(|r| r.stamp() == stamp)),
                _ => (false, false, false, false),
            };
            match routes_step::forget_route_action(is_routed, is_moving, pool_matches, stamp_matches) {
                ForgetRouteAction::Vacate => Ok(RouteStep::Vacate),
                ForgetRouteAction::Conflict => Err(conflict(database)),
                ForgetRouteAction::Done => Ok(RouteStep::Done(())),
            }
        }).await
    }

    pub(super) async fn release_route_replacement(&self, cell: &Cell, previous: Db, successor: Db) -> Result<()> {
        let key = self.route_key(cell, previous)?;
        let Some(slot) = self.routes().read(&key).await? else { return Ok(()) };
        if let RouteState::Replacing { reference, database } = &slot.value.state
            && *database == successor
        {
            let key_ref = self.pool_reference_key(cell, previous, reference)?;
            self.pool_references().delete(&key_ref).await?;
            self.clear_route_intent(&slot, RouteState::Vacant).await?;
        }
        Ok(())
    }
}

fn next_position(observed: Option<&Tagged<RouteJournalBounds>>) -> Result<RoutePosition> {
    let tip = observed.map_or(RoutePosition::ORIGIN, |bounds| bounds.value.page.tip());
    let next = tip.next();
    if routes_step::next_route_position(tip.0).is_none() {
        return Err(unavailable("Route journal positions exhausted"));
    }
    Ok(next)
}

#[cfg(test)]
mod tests;
