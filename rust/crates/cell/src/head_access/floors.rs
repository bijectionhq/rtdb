//! The restorable floors an installation reads (round 30 item 2, wave 46 R2): one per writer incarnation of a
//! database, live and retired, across its restore chain, each lowered to the birth cut of every database a restore may
//! promote in its place.
//!
//! A database's writer incarnations are its birth and each in-place restore, which opens a new one at its marker and
//! retires the one before it. RTDB pairs every restore record with the incarnation it retired, so a reader keys its
//! own records by incarnation and never pairs them itself.
//!
//! - The live incarnation's floor is the database's restorable floor `F`, the restore chain's end.
//! - A retired incarnation's floor is `F` where `F` lies at or below the cap of the restore that retired it (inside
//!   the history it still shares with the live line, or below its opening), otherwise that cap: nothing of it above
//!   the cap can come back, since a restore never reinstates a cut inside an undone span.
//! - An incarnation the chain does not list was retired by a restore whose marker lies below `F`: all of it is below
//!   the floor.
//!
//! A restore may also promote a linked lineage child in the database's place: a fork child holds the database's
//! history through its birth cut and nothing restorable below it, and a child's own descendants hold only what the
//! child holds of the database. So every floor is lowered to the lowest birth cut among the linked fork children. The
//! lineage manifests are the only authority for the children; an unlinked (disposed) child is not a target.

#[path = "floors_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floors_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floors_w41_step;

use std::collections::BTreeSet;

use rtdb_seal_history::ChainEnd;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_lineage::{Birth, Parent};
use rtdb_unit_store::lineage;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::{IncorrectKind, Kind, LimitKind};

use super::*;
use super::head_access_step::{FloorCut, Survey, Target};

pub use rtdb_history::history_pin::{MAX_INCARNATIONS, MAX_RESTORE_TARGETS};

const PAGE_RESTORES: usize = 64;

const RESTORE_TARGETS: rtdb_value::error::Code = rtdb_value::error::Code::new(
    "rtdb.cell/restore-targets", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::BatchSize)),
);

/// One writer incarnation of a database.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Incarnation {
    /// The database's birth, until its first in-place restore.
    Birth,
    /// The incarnation the in-place restore whose record lies at `marker` opened.
    Restored { marker: Lsn },
}

impl Incarnation {
    fn opened_by(marker: Option<Lsn>) -> Self {
        marker.map_or(Self::Birth, |marker| Self::Restored { marker })
    }
}

/// The in-place restore that retired an incarnation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retirement {
    /// The restore record's position, where the next incarnation opened.
    pub marker: Lsn,
    pub marker_version: Version,
    /// The last version the restore kept.
    pub cap: Version,
    pub cap_time_micros: Option<i64>,
}

/// One restore record of the chain, newest first, as the floors read it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ChainRestore {
    pub(crate) retirement: Retirement,
    pub(crate) previous_marker: Option<Lsn>,
}

impl ChainRestore {
    async fn of(entry: &rtdb_log::sealed_frame::SealedRestore, history: &StoredSealHistory, log: &DatabaseLog) -> std::result::Result<Self, HistoryError<RouteGeneration>> {
        let previous_marker = match entry.previous_marker() {
            Some(version) => {
                let previous = history.predecessor(log, version).await?.marker_position();
                if !head_access_step::predecessor_descends(previous.0, entry.marker_position().0) {
                    return Err(HistoryError::Discontinuous);
                }
                Some(previous)
            }
            None => None,
        };
        Ok(Self {
            retirement: Retirement {
                marker: entry.marker_position(),
                marker_version: entry.marker_version(),
                cap: entry.cap_position(),
                cap_time_micros: entry.cap_time_micros(),
            },
            previous_marker,
        })
    }
}

/// The restorable floor of one writer incarnation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IncarnationFloor {
    pub incarnation: Incarnation,
    /// The restore that retired it; `None` for the live incarnation.
    pub retired: Option<Retirement>,
    /// The lowest cut, in the database's positions, a restore may still reinstate of it.
    pub floor: RestorableFloor,
}

/// The restorable floors of a database's writer incarnations, read in one head observation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncarnationFloors {
    pub head_version: u64,
    /// The database's own restorable floor: the restore chain's end.
    pub database: RestorableFloor,
    /// Newest first: the live incarnation, then each one the restore chain retired, back to the floor or birth.
    pub incarnations: Vec<IncarnationFloor>,
    /// Every promotable descendant whose birth bounds the floors, ascending; the database itself is not listed.
    pub targets: BTreeSet<Uuid>,
}

impl IncarnationFloors {
    /// The floors over `restores`, the chain newest first, with `database` the chain end's floor and `lowest_birth`
    /// the lowest birth cut among the database's linked fork children.
    pub(crate) fn of_chain(
        head_version: u64, database: RestorableFloor, live_marker: Option<Lsn>,
        restores: &[ChainRestore], lowest_birth: Option<RestorableFloor>,
        targets: BTreeSet<Uuid>,
    ) -> Self {
        let cut = |floor: RestorableFloor| FloorCut { position: floor.position, time: floor.time_micros };
        let lowered = |cap| {
            let selected = head_access_step::incarnation_floor(cut(database), cap, lowest_birth.map(cut));
            RestorableFloor { position: selected.position, time_micros: selected.time }
        };
        let live = IncarnationFloor {
            incarnation: Incarnation::opened_by(live_marker),
            retired: None,
            floor: lowered(None),
        };
        let retired = restores.iter().map(|restore| {
            let Retirement { cap, cap_time_micros, .. } = restore.retirement;
            IncarnationFloor {
                incarnation: Incarnation::opened_by(restore.previous_marker),
                retired: Some(restore.retirement),
                floor: lowered(Some(FloorCut { position: cap.0, time: cap_time_micros })),
            }
        });
        Self { head_version, database, incarnations: std::iter::once(live).chain(retired).collect(), targets }
    }
}

/// The database's own restorable floor: the head annex's, or for a fork that has not raised it, its birth cut. `roots` holds
/// the root that states the birth of a parked fork which never wrote.
pub(super) async fn own_floor(
    observed: &rtdb_log::scoped_head::HeadObservation, log: &DatabaseLog, roots: Option<&UnitStore>,
) -> Result<RestorableFloor> {
    let floor = RestorableFloor::from_head(&observed.head).map_err(keeper_refusal)?;
    if !head_access_step::needs_birth(floor.position) { return Ok(floor); }
    let birth = match observed.fork_birth(&log.db).map_err(keeper_refusal)? {
        Some(birth) => {
            let fork = birth.forked(log.facts())?.ok_or_else(rtdb_log::seal_pack::malformed)?;
            Some(fork.point().map(|cut| FloorCut { position: cut.cut.basis.version.0, time: cut.time_micros() }))
        }
        None => None,
    };
    let cold_cap = if birth.is_none() { inherited_version(observed, log, roots).await? } else { None };
    let selected = head_access_step::starting_floor(floor.time_micros, birth, cold_cap);
    Ok(RestorableFloor { position: selected.position, time_micros: selected.time })
}

/// The version that a parked fork inherited and wrote nothing above. `None` for any other head: a database that wrote has its
/// signed birth in the head.
async fn inherited_version(
    observed: &rtdb_log::scoped_head::HeadObservation, log: &DatabaseLog, roots: Option<&UnitStore>,
) -> Result<Option<u64>> {
    let sealed = if let Head::Sealed { cut, .. } = &observed.head.value { Some(cut.through.0) } else { None };
    if !floors_w41_step::wrote_nothing(sealed) { return Ok(None); }
    let roots = roots.ok_or_else(|| Anomaly::from_code(
        rtdb_cell_registers::errors::STORAGE_UNAVAILABLE, "The root that the database was born on is unavailable on this node",
    ))?;
    let image = StoredRoots(roots).image_of_head(&log.db, &observed.head).await?
        .ok_or_else(|| keeper_refusal(Cause::Corrupted))?;
    Ok(match image.decode()? {
        ColdRoot::Fork(fork) => Some(fork.frontier.0),
        ColdRoot::Empty { .. } | ColdRoot::Imported(_) | ColdRoot::Root(_) => None,
    })
}

fn too_many() -> Anomaly {
    Anomaly::from_code(RESTORE_TARGETS, "More incarnations or promotable databases than one answer covers")
}

fn page_end(end: &ChainEnd<FloorEvidence>) -> floors_step::PageEnd {
    match end {
        ChainEnd::More(next) => floors_step::PageEnd::More(next.0),
        ChainEnd::Birth => floors_step::PageEnd::Birth,
        ChainEnd::Floor(_) => floors_step::PageEnd::Floor,
    }
}

/// Every promotable descendant of `database`, and the lowest birth cut among its linked fork children.
async fn restore_targets(
    store: &UnitStore, database: Uuid,
) -> std::result::Result<(BTreeSet<Uuid>, Option<FloorCut>), HistoryError<RouteGeneration>> {
    let mut targets = BTreeSet::new();
    let mut lowest_birth = None::<FloorCut>;
    let mut pending = vec![database];
    while let Some(parent) = pending.pop() {
        for child in lineage::children(store, parent).await? {
            let target = head_access_step::target(database.as_u128(), parent.as_u128(), child.as_u128());
            if matches!(target, Target::Root) || !targets.insert(child) { continue; }
            if !head_access_step::fits_survey(Survey::Targets(targets.len()), MAX_RESTORE_TARGETS) {
                return Err(too_many().into());
            }
            lowest_birth = include_birth(store, child, target, lowest_birth).await?;
            pending.push(child);
        }
    }
    Ok((targets, lowest_birth))
}

async fn include_birth(
    store: &UnitStore, child: Uuid, target: Target, lowest_birth: Option<FloorCut>,
) -> std::result::Result<Option<FloorCut>, HistoryError<RouteGeneration>> {
    if matches!(target, Target::Direct)
        && let Some(Parent { birth: Birth::Fork { at, as_of } | Birth::BitemporalFork { at, as_of, .. }, .. }) = lineage::lineage(store, child).await?.born_of
    {
        return Ok(Some(head_access_step::lowest_birth(lowest_birth, FloorCut { position: at, time: as_of })));
    }
    Ok(lowest_birth)
}

impl HeadAccess {
    /// The restorable floor of every writer incarnation of `database` in `pool` ([`IncarnationFloors`]), its restore
    /// chain read through `history`, confirmed against an unchanged head. A moved or ended database is refused as the
    /// footprint is; past [`MAX_INCARNATIONS`] incarnations or [`MAX_RESTORE_TARGETS`] promotable descendants it is
    /// refused `rtdb.cell/restore-targets`.
    pub async fn incarnation_floors(
        &self, pool: &str, database: AdmittedDatabase, history: &StoredSealHistory,
    ) -> std::result::Result<IncarnationFloors, HistoryError<RouteGeneration>> {
        let database = database.uuid();
        let db = Db(database);
        let here = Pool::new(pool);
        let logs = self.logs.of(&here).await?;
        let log = logs.database(database);
        let observed = head_evidence::observe(&logs, db).await?;
        self.ended_or_moved(&here, db, &observed.head).await?;
        let own = own_floor(&observed, &log, Some(history.store())).await?;
        let live_marker = observed.last_restore(&log.db)?
            .map(|latest| latest.marker_position());

        let mut restores = Vec::new();
        let mut from = None;
        loop {
            let page = history.restore_chain(&log, self.registers.directory(), (&self.cell, &here), from, PAGE_RESTORES).await?;
            for entry in &page.entries {
                restores.push(ChainRestore::of(entry, history, &log).await?);
            }
            if !head_access_step::fits_survey(Survey::Retired(restores.len()), MAX_INCARNATIONS) {
                return Err(too_many().into());
            }
            let Some(next) = floors_step::following(page_end(&page.end)) else { break };
            from = Some(next);
        }

        let (targets, lowest_birth) = restore_targets(history.store(), database).await?;

        let current = log.observe_head().await.map_err(keeper_refusal)?.head.version;
        if !head_access_step::head_stood_still(observed.head.version.0, current.0) {
            return Err(keeper_refusal(Cause::HeadMoved { current: Box::new(observed.into_head()) }).into());
        }
        let lowest_birth = lowest_birth.map(|cut| RestorableFloor { position: cut.position, time_micros: cut.time });
        Ok(IncarnationFloors::of_chain(observed.head.version.0, own, live_marker, &restores, lowest_birth, targets))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn floor(position: u64) -> RestorableFloor {
        RestorableFloor { position, time_micros: Some(position as i64 * 10) }
    }

    fn restore(marker: u64, cap: u64, previous_marker: Option<u64>) -> ChainRestore {
        ChainRestore {
            retirement: Retirement { marker: Lsn(marker), marker_version: Version(marker), cap: Version(cap), cap_time_micros: Some(cap as i64 * 10) },
            previous_marker: previous_marker.map(Lsn),
        }
    }

    fn floors(database: u64, restores: &[ChainRestore], lowest_birth: Option<u64>) -> Vec<(Incarnation, u64)> {
        IncarnationFloors::of_chain(1, floor(database), restores.first().map(|restore| restore.retirement.marker), restores, lowest_birth.map(floor), BTreeSet::new())
            .incarnations.iter().map(|entry| (entry.incarnation, entry.floor.position)).collect()
    }

    #[test]
    fn only_a_missing_birth_yields_to_the_cold_cap() {
        let cap = head_access_step::starting_floor(Some(7), None, Some(11));
        assert_eq!((cap.position, cap.time), (11, Some(7)));
        let blank = head_access_step::starting_floor(Some(7), Some(None), Some(11));
        assert_eq!((blank.position, blank.time), (0, Some(7)));
        let fork = FloorCut { position: 19, time: None };
        let signed = head_access_step::starting_floor(Some(7), Some(Some(fork)), Some(11));
        assert_eq!((signed.position, signed.time), (19, None));
    }

    #[test]
    fn the_live_incarnation_takes_one_slot_and_the_root_is_not_a_target() {
        assert!(!head_access_step::fits_survey(Survey::Retired(3), 3));
        assert!(head_access_step::fits_survey(Survey::Retired(2), 3));
        assert!(head_access_step::fits_survey(Survey::Targets(3), 3));
        assert!(matches!(head_access_step::target(1, 2, 1), Target::Root));
        assert!(matches!(head_access_step::target(1, 1, 2), Target::Direct));
        assert!(matches!(head_access_step::target(1, 2, 3), Target::Indirect));
        let next = FloorCut { position: 7, time: Some(44) };
        let first = FloorCut { position: 7, time: None };
        assert_eq!(head_access_step::lowest_birth(Some(first), next).time, None);
        assert!(!head_access_step::head_stood_still(1, 2));
    }

    #[test]
    fn tied_restore_and_fork_bounds_preserve_the_first_witness() {
        let mut tied = restore(70, 40, Some(50));
        tied.retirement.cap_time_micros = None;
        let mut earlier = restore(50, 30, None);
        earlier.retirement.cap_time_micros = Some(-2);
        let projected = |birth| IncarnationFloors::of_chain(
            1, floor(40), Some(Lsn(70)), &[tied, earlier], Some(birth), BTreeSet::new(),
        ).incarnations;
        let tied_at_database = projected(RestorableFloor { position: 40, time_micros: Some(-1) });
        assert_eq!(tied_at_database[0].floor, floor(40));
        assert_eq!(tied_at_database[1].floor, floor(40));
        let tied_at_cap = projected(RestorableFloor { position: 30, time_micros: None });
        assert_eq!(tied_at_cap[1].floor, RestorableFloor { position: 30, time_micros: None });
        assert_eq!(tied_at_cap[2].floor, RestorableFloor { position: 30, time_micros: Some(-2) });
        assert!(head_access_step::predecessor_descends(50, 70));
        assert!(!head_access_step::predecessor_descends(70, 70));
    }

    #[test]
    fn a_database_never_restored_has_one_live_birth_incarnation_at_its_floor() {
        assert_eq!(floors(40, &[], None), vec![(Incarnation::Birth, 40)]);
    }

    #[test]
    fn a_retired_incarnation_the_floor_lies_inside_takes_the_chain_ends_floor() {
        // Birth retired by the restore at 50 that kept through 30; the floor 10 lies in what birth still shares.
        let incarnations = IncarnationFloors::of_chain(1, floor(10), Some(Lsn(50)), &[restore(50, 30, None)], None, BTreeSet::new()).incarnations;
        assert_eq!(incarnations[0], IncarnationFloor {
            incarnation: Incarnation::Restored { marker: Lsn(50) }, retired: None, floor: floor(10),
        });
        assert_eq!(incarnations[1].incarnation, Incarnation::Birth);
        assert_eq!(incarnations[1].retired, Some(Retirement { marker: Lsn(50), marker_version: Version(50), cap: Version(30), cap_time_micros: Some(300) }));
        assert_eq!(incarnations[1].floor, floor(10));
    }

    #[test]
    fn a_retired_incarnation_the_floor_passed_above_its_cap_takes_the_restores_cap() {
        // The floor 40 was raised into the span (30, 50) the restore undid: birth keeps nothing above 30 to restore.
        assert_eq!(floors(40, &[restore(50, 30, None)], None), vec![
            (Incarnation::Restored { marker: Lsn(50) }, 40),
            (Incarnation::Birth, 30),
        ]);
    }

    #[test]
    fn a_retired_incarnation_opened_above_the_floor_keeps_the_floor_a_later_restore_may_still_reach() {
        // A restore at 80 kept through 60 of the incarnation the restore at 50 opened; a restore may still reinstate
        // any cut from 10, so none of that incarnation's history is below its floor.
        assert_eq!(floors(10, &[restore(80, 60, Some(50)), restore(50, 30, None)], None), vec![
            (Incarnation::Restored { marker: Lsn(80) }, 10),
            (Incarnation::Restored { marker: Lsn(50) }, 10),
            (Incarnation::Birth, 10),
        ]);
    }

    #[test]
    fn a_chain_ending_at_the_floor_lists_the_incarnation_the_floor_lies_in() {
        // The restore at 50 follows one at 5, below the floor 20: the incarnation the restore at 5 opened is listed,
        // and nothing older.
        assert_eq!(floors(20, &[restore(50, 30, Some(5))], None), vec![
            (Incarnation::Restored { marker: Lsn(50) }, 20),
            (Incarnation::Restored { marker: Lsn(5) }, 20),
        ]);
    }

    #[test]
    fn a_promotable_fork_born_below_the_floor_lowers_every_incarnation_to_its_birth_cut() {
        assert_eq!(floors(40, &[restore(50, 30, None)], Some(25)), vec![
            (Incarnation::Restored { marker: Lsn(50) }, 25),
            (Incarnation::Birth, 25),
        ]);
    }

    #[test]
    fn a_promotable_fork_born_above_a_floor_leaves_it() {
        assert_eq!(floors(40, &[restore(70, 60, None)], Some(45)), vec![
            (Incarnation::Restored { marker: Lsn(70) }, 40),
            (Incarnation::Birth, 40),
        ]);
    }
}
