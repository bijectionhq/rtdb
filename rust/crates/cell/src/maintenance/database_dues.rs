//! The one way to arm a due that follows its database.
//!
//! Only the node of the pool that holds a database's head can run such a due, and a caller can sit in another pool: a fork
//! arms the erase of its ancestor. So the pool is never the caller's to choose. The due is armed where the database's
//! route names, and it counts as armed only when the route, read again after that, is the same. A move retires its
//! source's queue after it published the route, so it lists every due that was armed there
//! (`RTDB.Erase.MovedCopies.Followed.an_armed_due_reaches_its_database`).
//!
//! A node writes its own pool's queue and asks a node of any other pool ([`PoolDues`]): the policy of a node grants it no
//! other queue. A store without that port, as a test has it, writes them all.
//!
//! A write that was not confirmed can stay behind where its process stopped. The runner of that pool hands it over
//! ([`crate::maintenance::due_runner::DuePlace::Elsewhere`]).

use rtdb_cell_registers::records::RouteStamp;
use rtdb_store::register::{Cell, Db, Millis, Pool};
use rtdb_value::error::{Anomaly, BusyKind, Kind, Result};

use crate::maintenance::asked_dues::{AskedDues, AskedWork, WORKS_PER_REQUEST};
use crate::maintenance::due_queue::{ArmSchedule, DueKind, DueMarker, MarkerBody};
use crate::maintenance::due_store::DueStore;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_step;
use due_step::PoolSource;

/// How many placements one arm follows before its caller has to retry.
const PLACEMENTS: usize = 4;

/// A due that follows its database, not yet armed. The pool of its marker is replaced by the database's.
#[derive(Clone)]
pub struct DatabaseDue {
    pub(crate) marker: DueMarker,
    pub(crate) body: MarkerBody,
    pub(crate) schedule: ArmSchedule,
}

impl DatabaseDue {
    pub fn new(marker: DueMarker, armed_by: &str) -> Self {
        let body = MarkerBody::new(&marker, armed_by, None);
        // A held seat keeps this one after its next expiry, and the park then names the expiry itself.
        let schedule = if marker.kind == DueKind::RowExpiry { ArmSchedule::Advance } else { ArmSchedule::Keep };
        Self { marker, body, schedule }
    }

    /// A due that is to wait for `delay` from `now`, the wall clock of this node. It carries the wait, so a reader whose clock is
    /// right does not let it wait longer where this one was far ahead ([`crate::maintenance::wait_step`]).
    pub fn after(pool: &Pool, db: Db, kind: DueKind, now: Millis, delay: Millis, armed_by: &str) -> Self {
        let due = Self::new(DueMarker::of_db(pool.clone(), due_step::due_at(now, delay), kind, db), armed_by);
        Self { body: due.body.waiting_from(now), ..due }
    }

    pub fn named(marker: DueMarker, armed_by: &str, name: String) -> Self {
        let body = MarkerBody::new(&marker, armed_by, Some(name));
        Self { marker, body, schedule: ArmSchedule::Keep }
    }

    /// The follow-up that an [`crate::maintenance::due_queue::DueKind::AfterErase`] carries.
    pub(crate) fn after_erase(&self) -> Result<rtdb_history::attachment::due::AfterErase> {
        let invalid = || Anomaly::from_code(rtdb_cell_registers::errors::DUE_KEY, format!("{} carries no follow-up", self.marker.key()));
        rtdb_history::attachment::due::AfterErase::decode_invitation(self.body.name().ok_or_else(invalid)?).ok().flatten().ok_or_else(invalid)
    }

    /// An earlier time replaces the one that stands.
    pub(crate) fn advancing(self) -> Self { Self { schedule: ArmSchedule::Advance, ..self } }
}

impl DueStore {
    /// Arms `dues`, all of one database, in the pool that its route in `cell` names, and answers that pool. `asker` is the
    /// database that the caller acts for: the same one, or a relative whose head this node's pool holds.
    ///
    /// A database without a route is being born or has ended. Its dues go to the pool that holds its head, and before it
    /// has one to `unrouted`. `None` refuses then.
    /// An error says that nothing is armed for certain, so the caller still owes the dues. Arming them again arms the same.
    pub async fn arm_database_dues(&self, cell: &Cell, asker: Db, unrouted: Option<&Pool>, dues: &[DatabaseDue]) -> Result<Pool> {
        let db = one_database(dues)?;
        let mut placed = self.placed(cell, db, unrouted).await?;
        for _ in 0..PLACEMENTS {
            match self.peers() {
                Some(peers) if peers.own() != (cell, &placed.pool) => {
                    if peers.own().0 != cell {
                        return Err(Anomaly::from_code(rtdb_cell_registers::errors::DUE_KEY, format!("{db} is of another cell")));
                    }
                    for asked in asked_dues(db, asker, dues)? { peers.ask(&placed.pool, &asked).await?; }
                }
                _ => self.write_dues(&placed.pool, dues).await?,
            }
            let after = self.placed(cell, db, unrouted).await?;
            if after == placed { return Ok(placed.pool); }
            placed = after;
        }
        Err(unsettled(db))
    }

    /// Arms `dues`, all of one database, in `own`, the pool of this node, and nowhere else: a request from another pool is
    /// never passed on. An error says that nothing is armed for certain.
    pub async fn arm_asked_dues(&self, cell: &Cell, own: &Pool, dues: &[DatabaseDue]) -> Result<()> {
        let db = one_database(dues)?;
        let placed = self.placed(cell, db, None).await?;
        if placed.pool != *own { return Err(unsettled(db)); }
        self.write_dues(own, dues).await?;
        if self.placed(cell, db, None).await? == placed { Ok(()) } else { Err(unsettled(db)) }
    }

    /// The pool that a due of `db` goes to: the one its route names, and without a route the one that holds its head.
    /// `None` before the database has either, and for a store without peers, which reads no head.
    pub async fn placed_pool(&self, cell: &Cell, db: Db) -> Result<Option<Pool>> {
        if let Some(route) = self.control_records().read_route(cell, db).await? { return Ok(Some(route.value.pool)); }
        match self.peers() {
            Some(peers) if peers.own().0 == cell => peers.holder(db).await,
            _ => Ok(None),
        }
    }

    async fn write_dues(&self, pool: &Pool, dues: &[DatabaseDue]) -> Result<()> {
        let timers = self.timers();
        for due in dues { timers.arm_database_due(pool, due).await?; }
        Ok(())
    }

    async fn placed(&self, cell: &Cell, db: Db, unrouted: Option<&Pool>) -> Result<Placed> {
        if let Some(route) = self.control_records().read_route(cell, db).await? {
            return Ok(Placed { pool: route.value.pool.clone(), route: Some(route.value.stamp()) });
        }
        let held = self.placed_pool(cell, db).await?;
        let pool = match due_step::pool_source(held.is_some(), unrouted.is_some()) {
            PoolSource::Holder => held,
            PoolSource::Caller => unrouted.cloned(),
            PoolSource::Nobody => None,
        }.ok_or_else(|| unsettled(db))?;
        Ok(Placed { pool, route: None })
    }
}

/// Where a database's dues go, and the route that said so.
#[derive(PartialEq, Eq)]
struct Placed {
    pool: Pool,
    route: Option<RouteStamp>,
}

/// The requests that ask for `dues`, each work once.
fn asked_dues(database: Db, asker: Db, dues: &[DatabaseDue]) -> Result<Vec<AskedDues>> {
    let mut works: Vec<AskedWork> = Vec::new();
    for due in dues {
        if let Some(work) = due.asked()? && !works.contains(&work) { works.push(work); }
    }
    Ok(works.chunks(WORKS_PER_REQUEST).map(|works| AskedDues { database, asker, works: works.to_vec() }).collect())
}

fn one_database(dues: &[DatabaseDue]) -> Result<Db> {
    let followed: Vec<Option<u128>> = dues.iter().map(|due| due.marker.moving_database().map(|db| db.0.as_u128())).collect();
    due_step::one_followed(&followed).map(|db| Db(uuid::Uuid::from_u128(db)))
        .ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::DUE_KEY, "The dues do not all follow one database"))
}

fn unsettled(db: Db) -> Anomaly {
    Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), format!("The route of {db} is unsettled; arm its due again"))
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use rtdb_fold_persisted::obligations::DueReporter;
    use crate::maintenance::due_runner::CellDueReporter;

    /// Control 9 of `RTDB.Erase.MovedCopies`: the ancestor is in another pool, and only that pool runs its erase.
    #[tokio::test]
    async fn a_fork_arms_the_erase_of_an_ancestor_in_the_pool_that_holds_the_ancestor() {
        let registers = DueStore::in_memory();
        let (cell, here, there) = (Cell::new("cell"), Pool::new("fork"), Pool::new("ancestor"));
        let ancestor = Db(Uuid::from_u128(7));
        registers.control_records().publish_unnamed_route(&cell, &there, ancestor).await.unwrap();
        let reporter = CellDueReporter::new(registers.clone(), cell, here.clone(), "n");
        reporter.arm_erase(ancestor.0, Uuid::from_u128(8)).await.unwrap();
        let timers = registers.timers();
        assert_eq!(
            timers.markers_of(&there, &ancestor.to_string()).await.unwrap(),
            [DueMarker::of_db(there, 0, DueKind::Erasure, ancestor)],
        );
        assert!(timers.markers_of(&here, &ancestor.to_string()).await.unwrap().is_empty());
    }

    /// Only the refusal of a due that is wrong in itself is one for good. An unsettled route can settle.
    #[test]
    fn only_a_due_of_another_cell_is_refused_for_good() {
        let reporter = CellDueReporter::new(DueStore::in_memory(), Cell::new("cell"), Pool::new("pool"), "n");
        assert!(reporter.refuses_for_good(&Anomaly::from_code(rtdb_cell_registers::errors::DUE_KEY, "is of another cell")));
        assert!(!reporter.refuses_for_good(&unsettled(Db(Uuid::from_u128(7)))));
    }

    /// The eraser waits for the lease of a fork in another pool, and only that pool reaches the fork's writer.
    #[tokio::test]
    async fn an_eraser_arms_the_takeover_of_a_fork_in_the_pool_that_holds_the_fork() {
        let registers = DueStore::in_memory();
        let (cell, here, there) = (Cell::new("cell"), Pool::new("issuer"), Pool::new("fork"));
        let (issuer, fork) = (Uuid::from_u128(7), Db(Uuid::from_u128(8)));
        registers.control_records().publish_unnamed_route(&cell, &there, fork).await.unwrap();
        let reporter = CellDueReporter::new(registers.clone(), cell, here.clone(), "n");
        reporter.arm_hold_takeover(fork.0, issuer).await.unwrap();
        let timers = registers.timers();
        assert_eq!(
            timers.markers_of(&there, &fork.to_string()).await.unwrap(), [DueMarker::of_db(there, 0, DueKind::Awake, fork)],
        );
        assert!(timers.markers_of(&here, &fork.to_string()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_park_brings_the_expiry_that_a_held_seat_invited_forward() {
        let registers = DueStore::in_memory();
        let (cell, pool, db) = (Cell::new("cell"), Pool::new("p"), Db(Uuid::from_u128(5)));
        let at = |at| DueMarker::of_db(pool.clone(), at, DueKind::RowExpiry, db);
        for asked in [7_000, 4_000, 9_000] {
            registers.arm_database_dues(&cell, db, Some(&pool), &[DatabaseDue::new(at(asked), "n")]).await.unwrap();
        }
        assert_eq!(registers.timers().markers_of(&pool, &db.to_string()).await.unwrap(), [at(4_000)]);
    }

    #[tokio::test]
    async fn a_due_that_follows_its_database_has_no_other_way_into_a_queue() {
        let registers = DueStore::in_memory();
        let (pool, db) = (Pool::new("p"), Db(Uuid::from_u128(7)));
        let erasure = DueMarker::of_db(pool.clone(), 0, DueKind::Erasure, db);
        assert_eq!(registers.timers().arm(&erasure, "n").await.unwrap_err().code, rtdb_cell_registers::errors::DUE_KEY);
        assert!(!registers.timers().armed(&erasure).await.unwrap());
        let unbound = DueMarker::of_db(pool.clone(), 0, DueKind::Unbound, db);
        registers.timers().arm(&unbound, "n").await.unwrap();
        let mixed = [DatabaseDue::new(erasure, "n"), DatabaseDue::new(unbound, "n")];
        assert!(registers.arm_database_dues(&Cell::new("cell"), db, Some(&pool), &mixed).await.is_err());
    }

    /// The route decides, whichever pool the caller sits in.
    #[tokio::test]
    async fn a_due_goes_where_the_published_route_names() {
        use rtdb_cell_registers::records::{MoveAdmission, MoveReservation, Relocation, RouteGeneration};

        let registers = DueStore::in_memory();
        let (cell, from, to) = (Cell::new("cell"), Pool::new("source"), Pool::new("destination"));
        let db = Db(Uuid::from_u128(7));
        let records = registers.control_records();
        records.publish_unnamed_route(&cell, &from, db).await.unwrap();
        let order = Relocation::Balance(Uuid::from_u128(99));
        let MoveReservation::Selected(_) = records.reserve_route_move(
            &cell, &from, &to, db, RouteGeneration::FIRST, &order, MoveAdmission::Order { name: None },
        ).await.unwrap() else { panic!("expected a selected move") };
        let due = [DatabaseDue::new(DueMarker::of_db(from.clone(), 0, DueKind::Collect, db), "n")];
        // Until the move publishes its route, the source accepts dues, and its retirement carries them over.
        assert_eq!(registers.arm_database_dues(&cell, db, Some(&from), &due).await.unwrap(), from);
        records.publish_route_move(&cell, &from, db, &order).await.unwrap();
        assert_eq!(registers.arm_database_dues(&cell, db, Some(&from), &due).await.unwrap(), to);
        assert!(registers.timers().armed(&DueMarker::of_db(to, 0, DueKind::Collect, db)).await.unwrap());
    }
}
