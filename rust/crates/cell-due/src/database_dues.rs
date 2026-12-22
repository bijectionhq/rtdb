//! The one way to arm a due that follows its database.
//!
//! Only the node of the pool that holds a database's head can run such a due, and a caller can sit in another pool: a fork
//! arms the erase of its ancestor. So the pool is never the caller's to choose. The due is written where the database's
//! route names, and it counts as armed only when the route, read again after the write, is the same. A move retires its
//! source's queue after it published the route, so it lists every due that was armed there
//! (`RTDB.Erase.MovedCopies.Followed.an_armed_due_reaches_its_database`).
//!
//! A write that was not confirmed can stay behind where its process stopped. The runner of that pool hands it over
//! ([`crate::due_runner::DuePlace::Elsewhere`]).

use rtdb_cell_records::records::RouteRecord;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, BusyKind, Kind, Result};

use crate::due_queue::{ArmSchedule, DueMarker, MarkerBody};
use crate::due_store::DueStore;

/// How many placements one arm follows before its caller has to retry.
const PLACEMENTS: usize = 4;

/// A due that follows its database, not yet armed. The pool of its marker is replaced by the database's.
pub struct DatabaseDue {
    pub(crate) marker: DueMarker,
    pub(crate) body: MarkerBody,
    pub(crate) schedule: ArmSchedule,
}

impl DatabaseDue {
    pub fn new(marker: DueMarker, armed_by: &str) -> Self {
        let body = MarkerBody::new(&marker, armed_by, None);
        Self { marker, body, schedule: ArmSchedule::Keep }
    }

    pub fn named(marker: DueMarker, armed_by: &str, name: String) -> Self {
        let body = MarkerBody::new(&marker, armed_by, Some(name));
        Self { marker, body, schedule: ArmSchedule::Keep }
    }

    /// An earlier time replaces the one that stands.
    pub(crate) fn advancing(self) -> Self { Self { schedule: ArmSchedule::Advance, ..self } }
}

impl DueStore {
    /// Arms `dues`, all of one database, in the pool that its route in `cell` names, and answers that pool.
    ///
    /// `unrouted` is the pool for a database without a route: one that is being born, or that ended. `None` refuses then.
    /// An error says that nothing is armed for certain, so the caller still owes the dues. Arming them again arms the same.
    pub async fn arm_database_dues(&self, cell: &Cell, unrouted: Option<&Pool>, dues: &[DatabaseDue]) -> Result<Pool> {
        let db = one_database(dues)?;
        let records = self.control_records();
        let timers = self.timers();
        let mut route = records.read_route(cell, db).await?.map(|route| route.value);
        for _ in 0..PLACEMENTS {
            let pool = match (&route, unrouted) {
                (Some(route), _) => route.pool.clone(),
                (None, Some(pool)) => pool.clone(),
                (None, None) => return Err(unsettled(db)),
            };
            for due in dues { timers.arm_database_due(&pool, due).await?; }
            let after = records.read_route(cell, db).await?.map(|route| route.value);
            if after.as_ref().map(RouteRecord::stamp) == route.as_ref().map(RouteRecord::stamp) { return Ok(pool); }
            route = after;
        }
        Err(unsettled(db))
    }
}

fn one_database(dues: &[DatabaseDue]) -> Result<Db> {
    let mut databases = dues.iter().map(|due| due.marker.moving_database());
    let first = databases.next().flatten();
    match first {
        Some(db) if databases.all(|other| other == Some(db)) => Ok(db),
        _ => Err(Anomaly::from_code(rtdb_cell_records::errors::DUE_KEY, "The dues do not all follow one database")),
    }
}

fn unsettled(db: Db) -> Anomaly {
    Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), format!("The route of {db} is unsettled; arm its due again"))
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use crate::due::DueReporter;
    use crate::due_queue::DueKind;
    use crate::due_runner::CellDueReporter;

    /// Control 9 of `RTDB.Erase.MovedCopies`: the ancestor is in another pool, and only that pool runs its erase.
    #[tokio::test]
    async fn a_fork_arms_the_erase_of_an_ancestor_in_the_pool_that_holds_the_ancestor() {
        let registers = DueStore::in_memory();
        let (cell, here, there) = (Cell::new("cell"), Pool::new("fork"), Pool::new("ancestor"));
        let ancestor = Db(Uuid::from_u128(7));
        registers.control_records().publish_unnamed_route(&cell, &there, ancestor).await.unwrap();
        let reporter = CellDueReporter::new(registers.clone(), cell, here.clone(), "n");
        reporter.arm_erase(ancestor.0).await.unwrap();
        let timers = registers.timers();
        assert_eq!(
            timers.markers_of(&there, &ancestor.to_string()).await.unwrap(),
            [DueMarker::of_db(there, 0, DueKind::Erasure, ancestor)],
        );
        assert!(timers.markers_of(&here, &ancestor.to_string()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_due_that_follows_its_database_has_no_other_way_into_a_queue() {
        let registers = DueStore::in_memory();
        let (pool, db) = (Pool::new("p"), Db(Uuid::from_u128(7)));
        let erasure = DueMarker::of_db(pool.clone(), 0, DueKind::Erasure, db);
        assert_eq!(registers.timers().arm(&erasure, "n").await.unwrap_err().code, rtdb_cell_records::errors::DUE_KEY);
        assert!(!registers.timers().armed(&erasure).await.unwrap());
        let awake = DueMarker::of_db(pool.clone(), 0, DueKind::Awake, db);
        registers.timers().arm(&awake, "n").await.unwrap();
        let mixed = [DatabaseDue::new(erasure, "n"), DatabaseDue::new(awake, "n")];
        assert!(registers.arm_database_dues(&Cell::new("cell"), Some(&pool), &mixed).await.is_err());
    }

    /// The route decides, whichever pool the caller sits in.
    #[tokio::test]
    async fn a_due_goes_where_the_published_route_names() {
        use rtdb_cell_records::records::{MoveAdmission, MoveReservation, Relocation, RouteGeneration};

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
        assert_eq!(registers.arm_database_dues(&cell, Some(&from), &due).await.unwrap(), from);
        records.publish_route_move(&cell, &from, db, &order).await.unwrap();
        assert_eq!(registers.arm_database_dues(&cell, Some(&from), &due).await.unwrap(), to);
        assert!(registers.timers().armed(&DueMarker::of_db(to, 0, DueKind::Collect, db)).await.unwrap());
    }
}
