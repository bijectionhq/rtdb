//! A shard's row expiry sweep (SHARD-v2 R11 on §6, `tx-expires`).
//!
//! Each shard sweeps the typed rows it owns, as the single-shard writer sweeps its database's
//! ([`crate::multi::expiry`], whose page planner both share), with four differences the shard's place in the version line
//! makes:
//!
//! - **Owned places only.** The pass seeks, and iterates its cursor, only over the places the shard owns at its cut
//!   (`owner_at(cell, cut)`): a row at a cell another shard owns is skipped, so two shards never nominate one row.
//! - **Per-shard arming.** The shard arms its own next due, the earliest future expiry its pass found among its places.
//!   The arming is keyed by the head and by the placement map's version: a `Place` that moves places to or from the shard
//!   (a split's receiver, a merge's receiver, a giver) ends it, and the shard inspects again. A successor of the shard (a
//!   failover, a recovery) is a new writer, which begins with an inspection.
//! - **Judged at the grant.** A page is a typed sweep submission decided like any write: at the `(v, t)` the shard's grant
//!   assigned, which revalidates each nominated entry against the stored versions and refuses an entry not yet expired at
//!   `t`. The arming clock, a reading of the wall the shard holds in place of the wall itself, arms the timer and bounds what
//!   a pass nominates; no decision reads it.
//! - **R12.** A page deletes the rows it expires, so their deadlines and fired slots end in the same append
//!   ([`crate::DeadlineSink`]), and its receipt names them.

use std::{sync::Arc, time::Duration};

use rtdb_value::place::split_key;
use {
    rtdb_typed::submit::{Evidence, Refusal, SWEEP_PRINCIPAL, Submit, WindowSide},
    rtdb_tx::transact::GuardedWrite,
};
use rtdb_tx::{transact::HeadState, typed::placer::{Locator, TypedPlaces}};
use rtdb_value::{cell::Cell, error::Result, id::{Place, TableRef}};

use rtdb_writer::expiry::{ArmingClock, CLOCK_RETRY_MICROS, Scan, Step, Work, expiry_indexes, expiry_step, sweep_error};

use super::{ShardRequest, ShardWriter};

/// The cell the typed row stored at `row_key` of `table` lies at under `head`'s catalog: where a row deadline's due finds
/// the shard that owns the row (SHARD-v2 R4, R57 §1), and how a handoff tells which rows it moves (SHARD-v2 R12). `places`
/// locates the key's place name under the table, [`declared_place`](rtdb_tx::typed::placer::declared_place) in every
/// database. A key that names no place lies at `Home`.
pub fn row_cell(head: &HeadState, table: &TableRef, row_key: &[u8]) -> Cell {
    row_cell_by(&Locator::new(head, rtdb_tx::typed::placer::declared_place), table, row_key)
}

/// [`row_cell`] under `locator`, which the placer a writer holds may have replaced.
pub fn row_cell_by(locator: &Locator, table: &TableRef, row_key: &[u8]) -> Cell { locator.cell(table, row_key) }

impl ShardWriter {
    /// This writer, arming its sweep and bounding its nominations by `clock`.
    pub(crate) fn with_arming_clock(mut self, clock: ArmingClock) -> Self {
        self.arming = Some(clock);
        self
    }

    /// This writer, locating a typed row's place name at `places` (the declared placement by default).
    pub(crate) fn with_typed_places(mut self, places: TypedPlaces) -> Self {
        self.typed_places = places;
        self
    }

    /// Begins another inspection at the next turn: a split or a merge moved places to or from this shard.
    pub(crate) fn invalidate_expiry(&mut self) { self.expiry.invalidate(); }

    /// When this shard's next sweep is due, in the microseconds of its wall clock: the earliest future expiry among its
    /// own places that its last complete pass found, while the head and the placement map are the ones it found it at,
    /// and otherwise now. `None` where the shard holds no expiry index, has no wall clock or is fenced.
    pub(crate) fn expiry_due(&self) -> Option<i64> {
        self.arming.as_ref()?;
        if self.fenced() {
            return None;
        }
        let head = self.head();
        let cut = head.cut();
        expiry_indexes(head).next()?;
        self.expiry.due(cut.basis.position(), head.meta.shard_placement().version(), cut.system_time.0)
    }

    /// How long until the sweep is due, or `None` where none is armed.
    pub(crate) fn expiry_delay(&self) -> Option<Duration> {
        let at = self.expiry_due()?;
        Some(self.expiry.delay(at, (self.arming.as_ref()?)()))
    }

    /// Defers the sweep by a clock retry: a seek or a decision failed, or the grant's time was behind an expiry the wall
    /// clock had reached.
    pub(crate) fn defer_expiry(&mut self) {
        if let Some(clock) = &self.arming {
            self.expiry.retry_at = Some(clock().saturating_add(CLOCK_RETRY_MICROS));
        }
    }

    /// One turn of the shard's pass: a bounded page of due entries at its next owned place, decided as a typed write at the
    /// grant it takes, or a step past a place or an index. Answers whether it wrote.
    pub(crate) async fn sweep_expiry_page(&mut self) -> Result<bool> {
        let clock = self.arming.clone().ok_or_else(|| sweep_error("A shard sweeps expiry against an arming clock"))?;
        if self.fenced() {
            return Ok(false);
        }
        let head = self.head().clone();
        let cut = head.cut();
        let basis = cut.basis.position();
        let placement = head.meta.shard_placement().version();
        let mut scan = match &self.expiry.work {
            Work::Scan(scan) => scan.clone(),
            Work::Inspect | Work::Armed { .. } => Scan {
                cursor: None,
                through: clock().max(cut.system_time.0),
                next_expiry: None,
                basis,
                revisit: false,
            },
        };
        // A write behind the cursor may have made another row eligible. Finish this pass, then rescan.
        scan.revisit |= scan.basis != basis;
        scan.basis = basis;
        // The places the shard owns at its cut: every other place is skipped whole.
        let step = {
            let memory = Arc::clone(self.pipeline.durable().memory());
            let (shard, locator) = (self.shard, Locator::new(&head, self.typed_places));
            let owned = head.meta.shard_placement().clone();
            // `expiry_step` asks by a row's place name, the unit its pages are keyed by (SHARD-v2 R57 §3). A place several shards own
            // is swept by each of them: a shard's expiry index holds the entries of its own rows (a derived entry lies at its base
            // row's cell and moves with it), so no row is nominated by two shards, and each owner folds what it swept into its own
            // partial of the place.
            let owns = move |table: &TableRef, name: &[u8]| owned.owner_shards_at(locator.place(table, name), basis)
                .is_ok_and(|owners| owners.contains(&shard));
            expiry_step(&head, &self.buffers, &memory, &scan, &owns).await?
        };
        let mut wrote = false;
        match step {
            Step::Page { after, entries } => {
                if !entries.is_empty() {
                    let anchor = entries.first().and_then(|entry| split_key(&entry.key).map(|(name, _)| (self.typed_places)(&head, &entry.table.table_ref(), name)))
                        .unwrap_or(Place::Home);
                    let database = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(cut.basis.database_id())).bytes();
                    let mut write = GuardedWrite::adapter(SWEEP_PRINCIPAL, Submit::sweep(database, basis, entries));
                    write.anchor = anchor;
                    let receipt = self.run(&[ShardRequest::Plain(write)]).await.remove(0)?;
                    match receipt.adapter {
                        Some(Evidence::Applied { .. }) => wrote = true,
                        Some(Evidence::Validated { .. }) => {}
                        Some(Evidence::Unrecorded(Refusal::OutsideWindow(WindowSide::Early))) => {
                            self.defer_expiry();
                            return Ok(false);
                        }
                        other => return Err(sweep_error(format!("Expiry sweep at {basis} answered {other:?}"))),
                    }
                    let applied = self.head().cut().basis.position();
                    scan.revisit |= applied != receipt.basis.position();
                    scan.revisit |= !wrote && applied != basis;
                    scan.basis = applied;
                }
                scan.cursor = Some(after);
            }
            Step::Place { after, next_expiry } => {
                scan.next_expiry = Some(scan.next_expiry.map_or(next_expiry, |old| old.min(next_expiry)));
                scan.cursor = Some(after);
            }
            Step::Skip(after) => scan.cursor = Some(after),
            Step::End => {
                self.expiry.work = if scan.revisit {
                    Work::Inspect
                } else {
                    Work::Armed { basis, placement, next_expiry: scan.next_expiry }
                };
                self.expiry.retry_at = None;
                if scan.next_expiry.is_some_and(|at| at <= clock()) {
                    self.defer_expiry();
                }
                return Ok(false);
            }
        }
        self.expiry.work = Work::Scan(scan);
        self.expiry.retry_at = None;
        Ok(wrote)
    }
}
