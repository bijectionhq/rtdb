//! A database's erase ledger (IDEAL §6.2 step 1): one create-only entry per erase it admitted, naming the subjects'
//! `iid`s by table, each with the event ordinal its erase took, the admission time `t_e` and the legal deadline
//! `erase_by`, and the digests of the units an erase by unit closed. Its writer writes an entry before the erase is
//! acknowledged.
//!
//! The entries of a fork family's root are the family's one record of which units are closed: every database of the
//! family, a fork taken before the erase, one taken after it and every restore-chain incarnation alike, reads them
//! (`ErasureReader`) before it decides a write, so none lands a row carrying a closed unit once the erase is
//! acknowledged. The entry is written, and the masking mark raised past it, before the acknowledgement.
//!
//! Nothing copies an entry. The issuer's compaction masks its own entries; a descendant reads every ancestor's entries
//! by reference; the issuer's erase job reads its own to find what each erase reached in it and in every descendant.
//! What the erase job records of its own progress beside the ledger is `erase_progress`'s.

use rtdb_storage_encoding::coord::HOME_OWNER;
use rtdb_unit_contract::scoped_path::ScopedObjectPath;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_store::register::Db;
pub use super::masking_mark::MaskingMark;
use super::masking_mark::{LostMark, MaskingMarkRegisters, decision::{Counted, ProvedMark, closes_the_record, counted, ended_standing, is_held, is_later, is_whole, may_enter, same_resolutions}, missing, skipped, unconfigured};
use super::{closed_units::{OpenRuns, Relied, Uncounted, relied_on}, failed_read::FailedRead, finished, looked_up::OwnAnswers, mark_age::{self, MarkSource}, retirement, settled::{Kept, Root, RootPastErases, Settled, opening}};
use rtdb_keys::keyrings::{L_KEY, KeyLeaseTime};
use rtdb_keys::lineage::{ErasedPlaces, ErasedRows, LineageKeys};
pub use crate::entry_read::{entry, written_entry};
pub use crate::ledger_storage::{Entry, family_mask_digest, page_key, put_once, put_unit, stored_positions};
use crate::ledger_storage::{ENTRY, PAGE, corrupt, decode_entry, entries, entry_key, fold_ledger_names, pages, parse_hex_position, stored_listing, tagged};
#[cfg(test)]
use crate::ledger_storage::{evidence_of, page_prefix};
use rtdb_fold_core::erasure::{
    Closes, EraseInflight, EraseMark, ErasedSubjects, LedgerMark, LineageErasures,
    PublicationAdmission, RunsOfUnits, admit_publication,
};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_dr_recovery::family_head::{
    FamilyAddress,
    erase_seal::{AppendGroup, EraseActivation, FamilyErase, SealMaterial, SealPreparation, SealRefusal, SourceIssuance},
    recovery::{family_state::{FamilyEraseEffect, FamilyHeads}, image::AppliedClosure},
};
use rtdb_unit_contract::key::ObjectKey;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_storage_encoding::{coord::{DatabaseId, Version}, id::Iid};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::{id::TableRef, ordered_hex}};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod limits;

pub use limits::{LedgerRoom, SUBJECT_BYTES};
use limits::{FormedPage, StatusRead};

/// The subjects one ledger page holds, which bounds what a merge holds of each erase it masks.
pub const LEDGER_PAGE_SUBJECTS: usize = 4096;

pub fn overtaken_refusal() -> Anomaly {
    Anomaly::from_code(crate::errors::PUBLISH_LEDGER_OVERTAKEN,
        "An erase ledger of the lineage chain holds an entry newer than the job was planned against; it is planned again")
}

impl Entry {
    /// When the files that hold its units are due to be rewritten, by which writes are held back where the removal falls
    /// behind. A resolution or continuation inherits the original deadline and has at least one day for removal.
    pub(crate) fn removal_due(&self) -> Timestamp {
        let earlier = !self.resolves.is_empty() || self.part_of.is_some();
        let window = rtdb_domain::lapse::arm(self.t_e, rtdb_fold_core::erasure::ERASE_WINDOW);
        Timestamp(limits::removal_due(self.erase_by.0, earlier, window.map(|end| end.0)))
    }

    /// Projects only the effect other members owe from an issuer's erase by unit.
    pub(crate) fn family_erase(&self, position: Version) -> Result<Option<FamilyErase>> {
        if self.units.is_empty() || !self.resolves.is_empty() {
            return Ok(None);
        }
        self.inflight()?;
        Ok(Some(FamilyErase {
            position,
            effect: FamilyEraseEffect {
                t_e: self.t_e,
                erase_by: self.removal_due(),
                inflight_micros: self.inflight_micros,
                units: self.units.iter().copied().collect(),
            },
        }))
    }

    /// Reads this entry, `issuer`'s at `position`, into `erased`, the masks of `issuer`'s ledger: its subjects and exact
    /// versions, the units it closed, and, for an erase `issuer` issued itself, the family erase every other member
    /// owes a resolution; for a member's resolution, the family erases it resolves.
    fn read_into(&self, erased: &mut LineageErasures, issuer: Uuid, position: u64, subjects: &ErasedSubjects) -> Result<()> {
        erased.record_boundaries(*issuer.as_bytes(), subjects);
        self.read_beside_rows(erased, issuer, position)
    }

    /// [`Self::read_into`] for an entry whose rows stay in the ledger ([`LineageErasures::leave_out`]), but for `held`, those of
    /// the tables that [`asks_beside_files`] names.
    fn read_leaving_rows(&self, erased: &mut LineageErasures, issuer: Uuid, position: u64, held: &ErasedSubjects) -> Result<()> {
        erased.record_boundaries(*issuer.as_bytes(), held);
        let left = self.tables.iter().map(|(table, _)| table).filter(|table| !asks_beside_files(table));
        erased.leave_out(*issuer.as_bytes(), position, self.t_e, left);
        self.read_beside_rows(erased, issuer, position)
    }

    /// All that this entry says beside its rows.
    fn read_beside_rows(&self, erased: &mut LineageErasures, issuer: Uuid, position: u64) -> Result<()> {
        let deadline = self.inflight()?.deadline(self.t_e);
        erased.record_inflight_until(self.t_e, deadline);
        erased.close_units(self.units.iter().copied(), deadline);
        erased.due_units(self.units.iter().copied(), self.removal_due());
        self.read_family(erased, issuer, position);
        Ok(())
    }

    /// What this entry says of the erases of the family: its own, the one that it continues and those that it resolves.
    fn read_family(&self, erased: &mut LineageErasures, issuer: Uuid, position: u64) {
        if self.resolves.is_empty() {
            erased.issue_family(*issuer.as_bytes(), position, self.erase_by, self.units.iter().copied());
        }
        if self.rows_owed {
            erased.owe_rows(*issuer.as_bytes(), position);
            erased.record_part(*issuer.as_bytes(), position, self.erase_by);
        }
        if let Some((family, at)) = self.part_of { erased.record_part(family, at, self.erase_by); }
        for (family, at) in &self.resolves { erased.resolve(*family, *at, Version(position)); }
    }
}

/// Whether the masks of `table` are asked about a row that no file named. The lifecycle row of a router names its model, and a
/// fork from a cut before the erase of the model keeps the row as it was. The masks alone say there that the model is erased, so
/// an opening always holds them. The models are few.
fn asks_beside_files(table: &TableRef) -> bool { *table == rtdb_index::generation::router_models_table() }

/// Up to [`LEDGER_PAGE_SUBJECTS`] of one table's erased `iid`s, ascending, every one above the page before, each with
/// the event ordinal of its erase at the entry's `t_e`: a version of it ordered after that, a put later in the erase's
/// own transaction, is new data. A page of an erase by unit names exact versions instead, each by its iid, its system
/// time in microseconds and its event ordinal, after every page of whole subjects. The last pages hold the places of the
/// erased rows, ascending, each only as its keyed digest (`LineageKeys::change_place`).
#[derive(Serialize, Deserialize)]
struct Page {
    subjects: Vec<([u8; 16], u64)>,
    versions: Vec<([u8; 16], i64, u64, u64)>,
    places: Vec<[u8; 16]>,
}

/// One page of an entry: its whole subjects, each with its erase's event ordinal, its exact versions and its places.
struct PageSubjects {
    whole: Vec<(Iid, u64)>,
    exact: Vec<(Iid, EraseMark)>,
    places: Vec<Iid>,
}

/// Every prefix `issuer`'s ledger lives under in `domain`: its entries, their pages, its puncture records, the
/// markers of its settled entries, and its runs of closed units with their markers.
pub fn prefixes(domain: &str, issuer: Uuid) -> Result<[ScopedObjectPath; 6]> {
    Ok([entries(domain, issuer)?, pages(domain, issuer)?, punctured_prefix(domain, issuer)?, crate::settled::directory(domain, issuer)?,
        crate::closed_units::markers(domain, issuer)?, crate::closed_units::stored(domain, issuer)?])
}

pub use crate::mark_age::AncestorMarks;

/// Passive: the masking marks of one domain's databases, in the directory's registers, each ancestor's held by this
/// node for at most [`L_KEY`] on its lease clock. Its clones share what they hold, and nobody waits on it.
#[derive(Clone)]
pub struct MaskingMarks {
    registers: rtdb_store::register::RegisterStore,
    domain: String,
    clock: Arc<dyn KeyLeaseTime>,
    /// Each database's mark as last read, with the end of its lease.
    held: Arc<std::sync::Mutex<BTreeMap<Uuid, (MaskingMark, Duration)>>>,
    /// Through which erase each database is known to have settled every one. A published receipt is final, so this only rises.
    settled: Arc<std::sync::Mutex<BTreeMap<Uuid, u64>>>,
}

/// What a ledger says of the erases of its database through one position ([`MaskingMarks::earliest_unsettled`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unsettled {
    /// Each of them settled.
    Nothing,
    /// The earliest legal deadline of those that did not settle.
    Due(Timestamp),
    /// The ledger accounts for no erase at the position. Its entry is not published yet, or it was lost, or the erase is of
    /// another ledger.
    NotEntered,
}

impl MaskingMarks {
    pub fn new(registers: rtdb_store::register::RegisterStore, domain: String, clock: Arc<dyn KeyLeaseTime>) -> Self {
        Self { registers, domain, clock, held: Arc::default(), settled: Arc::default() }
    }

    pub fn purge_archive(&self, store: &UnitStore) -> super::purge_archive::PurgeArchive<'_> {
        super::purge_archive::PurgeArchive::new(&self.registers, &self.domain, store.recovery_bucket().map(str::to_owned))
    }

    pub fn unproven(&self) -> super::unproven::UnprovenErases<'_> {
        super::unproven::UnprovenErases::new(&self.registers, &self.domain)
    }

    pub(super) fn register_scope(&self) -> (&rtdb_store::register::RegisterStore, &str) {
        (&self.registers, &self.domain)
    }

    /// `db`'s mark as read within [`L_KEY`], else read afresh: what a descendant reads of an ancestor's masking.
    pub async fn leased(&self, db: Uuid) -> Result<MaskingMark> {
        if rtdb_buggify::buggify!("erase_ledger.mask.bypass_lease_cache", 120_000) {
            return self.fresh(db).await;
        }
        let held = self.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&db).copied();
        match held.filter(|(_, until)| self.clock.now() < *until) {
            Some((mark, _)) => Ok(mark),
            None => self.fresh(db).await,
        }
    }

    /// `db`'s mark read afresh, which the leases of this node's later reads start from.
    pub async fn fresh(&self, db: Uuid) -> Result<MaskingMark> {
        let started = self.clock.now();
        let mark = self.read(db).await?;
        self.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(db, (mark, started.saturating_add(L_KEY)));
        Ok(mark)
    }

    /// `db`'s mark; a database whose mark was never written reads as having masked nothing.
    pub async fn read(&self, db: Uuid) -> Result<MaskingMark> {
        Ok(MaskingMarkRegisters::new(&self.registers).masking_mark(&self.domain, Db(db)).await?.map(|mark| mark.value).unwrap_or_default())
    }

    /// [`Self::read`], and whether the mark is closed. A closed mark never moves again.
    pub async fn read_closing(&self, db: Uuid) -> Result<(MaskingMark, bool)> {
        MaskingMarkRegisters::new(&self.registers).closing(&self.domain, Db(db)).await
    }

    /// The mark of `db`, if it is closed.
    pub async fn closed(&self, db: Uuid) -> Result<Option<super::masking_mark::ClosedMark>> {
        MaskingMarkRegisters::new(&self.registers).closed(&self.domain, Db(db)).await
    }

    /// Reads an erase status from the committed prefix, using the live mark before opening the entry. `None` says that no erase
    /// was committed at `position`. A ledger that lost an entry cannot say so, and refuses.
    pub async fn committed_entry(&self, store: &UnitStore, issuer: Uuid, position: u64) -> Result<Option<Entry>> {
        retirement::require_entry(store, &self.domain, issuer, position).await?;
        match limits::status_read(self.read(issuer).await?.erase, position) {
            StatusRead::Newest => entry(store, &self.domain, issuer, position).await.map(Some),
            StatusRead::Covered => self.covered_entry(store, issuer, position).await,
            StatusRead::Uncommitted => Ok(None),
        }
    }

    /// The entry at `position`, below the mark of `issuer`. Where it is missing, the ledger must not have lost it.
    async fn covered_entry(&self, store: &UnitStore, issuer: Uuid, position: u64) -> Result<Option<Entry>> {
        match written_entry(store, &self.domain, issuer, position).await? {
            Some(entry) => Ok(Some(entry)),
            None => lost_entry(store, &self.domain, self, issuer).await?.map_or(Ok(None), Err),
        }
    }

    /// The positions a purge may act on and whether a prepared suffix still needs publication.
    pub async fn purge_positions(&self, store: &UnitStore, issuer: Uuid) -> Result<(Vec<u64>, bool)> {
        self.accounted_positions(store, issuer).await.map(|(_, positions, prepared)| (positions, prepared))
    }

    /// [`Self::purge_positions`] with the newest erase that the ledger accounts for: each erase of the log through there is
    /// listed or retired. Take the mark before listing, so a concurrent preparation cannot become a purge target.
    async fn accounted_positions(&self, store: &UnitStore, issuer: Uuid) -> Result<(Option<u64>, Vec<u64>, bool)> {
        if rtdb_buggify::buggify!("erase_ledger.purge.yield_before_scan", 120_000) {
            store.keys().monotonic().yield_now().await;
        }
        let mark = self.read(issuer).await?;
        let (retired, positions) = retained_positions(store, &self.domain, issuer).await?;
        let (mark, positions) = self.whole(store, issuer, mark, retired, positions).await?;
        let count = positions.len();
        let positions = committed_prefix(positions, issuer, mark, retired)?;
        let prepared = positions.len() < count;
        Ok((mark.erase, positions, prepared))
    }

    /// Whether the one entry that the ledger of `db` lists carries a later number than the first. More of them show that by
    /// themselves ([`is_whole`]).
    async fn is_numbered_later(&self, store: &UnitStore, db: Uuid, positions: &[u64]) -> Result<bool> {
        let [position] = positions else { return Ok(false) };
        match entry(store, &self.domain, db, *position).await {
            Ok(entry) => Ok(entry.number > 1),
            // The entry went after it was listed.
            Err(error) if FailedRead::of(&error) == FailedRead::Absent => Ok(false),
            // Its number is not known, also where it is damaged. So the ledger cannot be told from one that lost its mark.
            Err(error) => Err(unnumbered(db, *position, error)),
        }
    }

    /// Whether the ledger of `db`, which lists `positions` and has no mark at any position, shows that it once had one: its entry
    /// carries a later number than the first, or a settled marker or a run stands. Those are written only over marked entries.
    async fn had_a_mark(&self, store: &UnitStore, db: Uuid, positions: &[u64]) -> Result<bool> {
        if self.is_numbered_later(store, db, positions).await? { return Ok(true); }
        Ok(crate::settled::frontier(store, &self.domain, db).await?.is_some()
            || crate::closed_units::is_named(store, &self.domain, db).await?)
    }

    /// The mark of `db`, read afresh, for a reader that knows of `settled` entries. Refuses one that counts fewer: it was lost
    /// and opened again.
    async fn counting(&self, db: Uuid, retired: Option<retirement::Retirement>, settled: u64) -> Result<MaskingMark> {
        let mark = self.fresh(db).await?;
        if mark.over(retired).entries < settled { return Err(missing(Db(db))); }
        Ok(mark)
    }

    async fn read_listed_erases(
        &self, store: &UnitStore, issuer: Uuid, known: u64, through: u64, positions: Vec<u64>,
    ) -> Result<Vec<finished::Listed>> {
        let archive = self.purge_archive(store);
        let mut listed = Vec::new();
        let start = positions.partition_point(|at| *at <= known);
        for at in positions.into_iter().skip(start).take_while(|&at| limits::may_be_unsettled(at, known, through)) {
            let owes = match archive.read(issuer, at).await? {
                Some(_) => None,
                None => Some(entry(store, &self.domain, issuer, at).await?.erase_by.0),
            };
            listed.push(finished::Listed { at, owes });
        }
        Ok(listed)
    }

    /// Through which erase this node knows that each one of `issuer` settled. Zero where it knows of none.
    fn settled_through(&self, issuer: Uuid) -> u64 {
        match self.settled.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&issuer) {
            Some(&known) => known,
            None => 0,
        }
    }

    /// Find the earliest outstanding deadline through this version, including changes in the bound.
    pub async fn earliest_unsettled(&self, store: &UnitStore, issuer: Uuid, through: Version) -> Result<Unsettled> {
        let known = self.settled_through(issuer);
        if through.0 <= known { return Ok(Unsettled::Nothing); }
        let (mark, positions, _) = self.accounted_positions(store, issuer).await?;
        let listed = self.read_listed_erases(store, issuer, known, through.0, positions).await?;
        let (settled, unsettled) = match finished::through(through.0, mark, &listed) {
            finished::Through::Settled => (through.0, Unsettled::Nothing),
            finished::Through::Owed { due, settled } => (settled, Unsettled::Due(Timestamp(due))),
            finished::Through::NotEntered => return Ok(Unsettled::NotEntered),
        };
        let mut held = self.settled.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let held = held.entry(issuer).or_default();
        *held = settled.max(*held);
        Ok(unsettled)
    }

    /// Admits the entry of `db`'s erase at `position`, which follows the one at `after`, and gives `db` a mark at no position
    /// where its ledger never held an entry. Refused once `db` has ended, while the mark has not reached `after`, and where
    /// the ledger proves that the mark was lost: a new one would say that no erase was published. Answers which entry of the
    /// ledger it is, or `None` where the mark is past it, so it has to be written already.
    pub async fn open(&self, store: &UnitStore, db: Uuid, position: u64, after: Option<u64>) -> Result<Option<u64>> {
        let registers = MaskingMarkRegisters::new(&self.registers);
        let mut mark = self.read(db).await?;
        let (mut others, mut retired) = (0, false);
        if mark.erase.is_none() {
            let (before, positions) = retained_positions(store, &self.domain, db).await?;
            (others, retired) = (entries_beside(&positions, position), before.is_some());
            // Another publisher may have raised the mark meanwhile, and a second entry follows only that.
            mark = self.read(db).await?;
        }
        if !may_enter(mark.erase, after, others, retired) { return Err(unentered(db, mark, position, after)); }
        registers.open_masking_mark(&self.domain, Db(db)).await?;
        Ok(mark.number_of(position))
    }

    /// The mark to read `db`'s ledger with, and the entries listed after it was read. Refuses a mark that was lost
    /// ([`is_whole`]). One that names no position may be older than the listing, so the register is read once more: the first
    /// entry follows the register, and the second its first raise. That answer may be newer than the listing, so the ledger is
    /// listed again: only a listing after the mark holds each entry that the mark counts.
    async fn whole(
        &self, store: &UnitStore, db: Uuid, mark: MaskingMark, retired: Option<retirement::Retirement>, positions: Vec<u64>,
    ) -> Result<(MaskingMark, Vec<u64>)> {
        if mark.erase.is_some() || (positions.is_empty() && retired.is_none()) { return Ok((mark.over(retired), positions)); }
        let told = retired.is_some() || self.had_a_mark(store, db, &positions).await?;
        let read = self.reread(db, positions.len(), told).await?;
        let positions = positions_above(store, &self.domain, db, retirement::through(retired)).await?;
        require_frontier(store, &self.domain, db, retired).await?;
        Ok((read.over(retired), positions))
    }

    /// The entries of `db`'s ledger, listed as `positions` after `mark` was read, that count for a reader. Refuses a ledger
    /// that lacks any entry that the mark covers.
    pub(crate) async fn committed(
        &self, store: &UnitStore, db: Uuid, mark: MaskingMark, retired: Option<retirement::Retirement>, positions: Vec<u64>,
    ) -> Result<(Vec<u64>, Option<Relied>)> {
        let (mark, positions) = self.whole(store, db, mark, retired, positions).await?;
        let relied = relied_on(DatabaseId(*db.as_bytes()), &positions, mark.erase, mark.entries, retired);
        let positions = committed_prefix(positions, db, mark, retired)?;
        match relied {
            Ok(relied) => Ok((positions, Some(relied))),
            // The prefix just now refused a ledger that lacks an entry.
            Err(Uncounted::Moved | Uncounted::Short) => Err(retirement::erase_retired()),
        }
    }

    /// [`Self::whole`] for a ledger of which a reader took an entry, and which is not listed yet.
    async fn whole_over_a_told_erase(&self, db: Uuid, mark: MaskingMark) -> Result<MaskingMark> {
        if mark.erase.is_some() { return Ok(mark); }
        self.reread(db, 0, true).await
    }

    async fn reread(&self, db: Uuid, entries: usize, told: bool) -> Result<MaskingMark> {
        let register = MaskingMarkRegisters::new(&self.registers).masking_mark(&self.domain, Db(db)).await?;
        if !is_whole(register.as_ref().map(|mark| mark.value.erase), entries, told) { return Err(missing(Db(db))); }
        Ok(register.map(|mark| mark.value).unwrap_or_default())
    }

    /// The mark of `db` where it was lost, or was opened again at no position after that. The entries are opened, because only
    /// their numbers still show whether one of them was lost with it. `told` says that the caller knows of an erase that had its
    /// entry and was told, also where the ledger shows none.
    pub async fn lost(&self, store: &UnitStore, db: Uuid, told: bool) -> Result<Option<LostMark>> {
        let (retired, positions) = retained_positions(store, &self.domain, db).await?;
        let told = told || self.had_a_mark(store, db, &positions).await?;
        let registers = MaskingMarkRegisters::new(&self.registers);
        let Some(lost) = registers.lost(&self.domain, Db(db), positions, retired, told).await? else { return Ok(None) };
        let mut numbers = Vec::with_capacity(lost.positions().len());
        for &position in lost.positions() {
            numbers.push(entry(store, &self.domain, db, position).await?.number);
        }
        Ok(Some(lost.numbered(&numbers)))
    }

    /// Puts a `lost` mark back where the log and the ledger prove it stood. Whether it did ([`MaskingMarkRegisters::restore`]).
    pub async fn restore(&self, lost: &LostMark, proved: ProvedMark) -> Result<bool> {
        MaskingMarkRegisters::new(&self.registers).restore(&self.domain, lost, proved).await
    }

    /// Whether the ended `db` has a mark that its end still has to close, also one at no position that was never written. A closed
    /// mark is none, and neither is a lost one, which nobody can close ([`Self::standing`]).
    pub async fn is_left_open(&self, store: &UnitStore, db: Uuid) -> Result<bool> {
        let (retired, positions) = retained_positions(store, &self.domain, db).await?;
        let told = self.had_a_mark(store, db, &positions).await? || retired.is_some();
        // The register is read last: the first entry follows it, and the second follows its first raise.
        let registers = MaskingMarkRegisters::new(&self.registers);
        if registers.closed(&self.domain, Db(db)).await?.is_some() { return Ok(false); }
        let register = registers.masking_mark(&self.domain, Db(db)).await?.map(|mark| mark.value.erase);
        Ok(is_whole(register, positions.len(), told))
    }

    /// The mark of the database that `ended`. One that never wrote an entry has an open mark at no position.
    pub async fn standing(
        &self, store: &UnitStore, ended: impl Into<rtdb_frame_evidence::ended::EndedIssuer>,
    ) -> Result<super::masking_mark::MarkStanding> {
        use super::masking_mark::MarkStanding;
        let ended = ended.into();
        let registers = MaskingMarkRegisters::new(&self.registers);
        match registers.standing(&self.domain, ended).await? {
            None | Some(MarkStanding::Open(MaskingMark { erase: None, .. })) => {}
            Some(standing) => return Ok(standing),
        }
        let (retired, positions) = retained_positions(store, &self.domain, ended.database()).await?;
        // A mark that was lost and opened again stands at no position too, and closing it there would hide the loss.
        let told = retired.is_some() || self.had_a_mark(store, ended.database(), &positions).await?;
        // The first entry follows the register and the second its first raise, so the register is read once more.
        let found = registers.standing(&self.domain, ended).await?;
        let whole = stands_whole(found.as_ref(), positions.len(), told);
        Ok(ended_standing(found, whole, MarkStanding::Open(MaskingMark::default()), MarkStanding::Lost))
    }

    /// Closes the mark of the database that `ended`: none of its erases can be published after this. Closing a lost mark at no
    /// position would hide the loss, so it refuses as every reader does.
    pub async fn close(
        &self, store: &UnitStore, ended: impl Into<rtdb_frame_evidence::ended::EndedIssuer>,
    ) -> Result<super::masking_mark::ClosedMark> {
        let ended = ended.into();
        let (retired, positions) = retained_positions(store, &self.domain, ended.database()).await?;
        if self.read(ended.database()).await?.erase.is_none() {
            let told = retired.is_some() || self.had_a_mark(store, ended.database(), &positions).await?;
            self.reread(ended.database(), positions.len(), told).await?;
        }
        MaskingMarkRegisters::new(&self.registers).close(&self.domain, ended).await
    }

    /// Raises the mark over each written entry through `to`, and over `to`, written or not, of a database that may have no
    /// register yet.
    #[cfg(test)]
    async fn advance(&self, store: &UnitStore, db: Uuid, to: u64) -> Result<()> {
        MaskingMarkRegisters::new(&self.registers).open_masking_mark(&self.domain, Db(db)).await?;
        let mut positions = listed(store, &self.domain, db).await?;
        positions.retain(|&position| position < to);
        positions.push(to);
        for position in positions {
            let Some(number) = self.read(db).await?.number_of(position) else { continue };
            self.raise(db, position, None, number).await?;
        }
        Ok(())
    }

    async fn raise(&self, db: Uuid, to: u64, after: Option<u64>, number: u64) -> Result<()> {
        MaskingMarkRegisters::new(&self.registers).advance_masking_mark(&self.domain, Db(db), to, after, number).await
    }

    /// Whether a live masking mark is past the entry captured for its database.
    async fn marked_past(&self, ledgers: &LedgerMark) -> Result<bool> {
        for (db, newest) in &ledgers.0 {
            let db = Uuid::from_bytes(*db);
            let mut mark = self.read(db).await?;
            if newest.is_some() { mark = self.whole_over_a_told_erase(db, mark).await?; }
            if mark.erase > *newest { return Ok(true); }
        }
        Ok(false)
    }
}

/// Whether the register as `found` can stand over a ledger that lists `entries` and, where `told`, once had a mark
/// ([`is_whole`]). A closed mark never moves again, so it is as it was closed.
fn stands_whole(found: Option<&super::masking_mark::MarkStanding>, entries: usize, told: bool) -> bool {
    use super::masking_mark::MarkStanding;
    match found {
        Some(MarkStanding::Open(mark)) => is_whole(Some(mark.erase), entries, told),
        Some(MarkStanding::Closed(_) | MarkStanding::Lost) => true,
        None => is_whole(None, entries, told),
    }
}

/// Where the erase job records, for each of `issuer`'s erases, that its keyring swap punctured, and under it each
/// database whose log has carried a `Punctured` for it.
fn punctured_prefix(domain: &str, issuer: Uuid) -> Result<ScopedObjectPath> {
    Ok(ScopedObjectPath::new(format!("data/{domain}/erase-ledger/punctured"), issuer)?)
}

/// Records that the erase job's swap for `issuer`'s erase at `position` punctured; create-only.
pub async fn record_punctured(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<()> {
    put_once(store, &punctured_prefix(domain, issuer)?.object(format!("{position:016x}"))?).await
}

/// The database whose log carries, or owes, a `Punctured`. The record's name also holds the erase's issuer, a database too,
/// so the two are not of one type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LoggingDatabase(pub Uuid);

/// Records that `database`'s log carries a `Punctured` for `issuer`'s erase at `position`; create-only.
pub async fn record_logged_puncture(store: &UnitStore, domain: &str, issuer: Uuid, position: u64, database: LoggingDatabase) -> Result<()> {
    put_once(store, &punctured_prefix(domain, issuer)?.object(format!("{position:016x}/{}", database.0.simple()))?).await
}

pub use super::finished::PunctureLeft;

/// What is left to write before `database`'s log shows the punctures of `issuer`'s erase at `position`. `swept` counts the
/// punctures that its passes recorded, and `unfinished` says that a pass recorded what it was about to puncture and never what
/// it did. Either one owes the record even if the base is absent.
pub async fn puncture_left(
    store: &UnitStore, domain: &str, issuer: Uuid, position: u64, database: LoggingDatabase, swept: u64, unfinished: bool,
) -> Result<PunctureLeft> {
    async fn present(store: &UnitStore, key: ObjectKey) -> Result<bool> {
        match store.read_object(&key, ObjectRead::Fresh).await {
            Ok(bytes) if bytes.is_empty() => Ok(true),
            Ok(_) => Err(corrupt(format!("Puncture marker {} carries unexpected body bytes", key.as_str()))),
            Err(rtdb_unit_contract::error::Error::MissingObject(_)) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
    let punctured = punctured_prefix(domain, issuer)?;
    let marked = present(store, punctured.object(format!("{position:016x}"))?).await?;
    if !finished::may_have_punctured(marked, swept, unfinished) { return Ok(PunctureLeft::Nothing); }
    let carried = present(store, punctured.object(format!("{position:016x}/{}", database.0.simple()))?).await?;
    Ok(finished::puncture_left(marked, swept, unfinished, carried))
}

/// The positions an issuer's erase pass punctured that the asking database's log does not yet carry,
/// built strictly from opened base units minus opened logged-sibling units for the asking database.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UnloggedPunctures(BTreeSet<u64>);

impl UnloggedPunctures {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }
    pub fn len(&self) -> usize { self.0.len() }
    pub fn contains(&self, position: u64) -> bool { self.0.contains(&position) }
    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ { self.0.iter().copied() }
}

impl IntoIterator for UnloggedPunctures {
    type Item = u64;
    type IntoIter = std::collections::btree_set::IntoIter<u64>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PunctureKey {
    Base { position: u64 },
    Logged { position: u64, database: Uuid },
}

impl PunctureKey {
    fn parse(directory: &ScopedObjectPath, key: &ObjectKey) -> Result<Self> {
        let Some(tail) = directory.name(key.as_str()) else {
            return Err(corrupt(format!("Unexpected punctured key {}", key.as_str())));
        };
        let mut parts = tail.split('/');
        match (parts.next(), parts.next(), parts.next()) {
            (Some(position), None, _) => Ok(Self::Base { position: parse_hex_position(position, key)? }),
            (Some(position), Some(database), None) => Ok(Self::Logged {
                position: parse_hex_position(position, key)?,
                database: ordered_hex::parse_simple_uuid(database)
                    .ok_or_else(|| corrupt(format!("Erase-ledger key {} has a malformed database segment", key.as_str())))?,
            }),
            _ => Err(corrupt(format!("Unexpected extra segment in punctured key {}", key.as_str()))),
        }
    }
}

impl PunctureKey {
    /// The marker for whoever asks what `database` still has to log. The siblings of other databases say nothing to it.
    fn asked_by(self, database: LoggingDatabase) -> Option<PunctureMarker> {
        match self {
            Self::Base { position } => Some(PunctureMarker::Base(position)),
            Self::Logged { position, database: by } if by == database.0 => Some(PunctureMarker::Logged(position)),
            Self::Logged { .. } => None,
        }
    }
}

/// One marker of an erase whose swap punctured, or whose puncture the asking database's log carries.
enum PunctureMarker {
    Base(u64),
    Logged(u64),
}

impl PunctureMarker {
    fn label(&self) -> &'static str {
        match self {
            Self::Base(_) => "Punctured base",
            Self::Logged(_) => "Logged puncture",
        }
    }
}

/// Opened evidence only. A sibling can come before its base or between two listings of that base.
#[derive(Default)]
struct PendingPunctures {
    unlogged: BTreeSet<u64>,
    logged: BTreeSet<u64>,
}

impl PendingPunctures {
    fn record(&mut self, marker: PunctureMarker) {
        match marker {
            PunctureMarker::Base(at) => {
                if !self.logged.contains(&at) { self.unlogged.insert(at); }
            }
            PunctureMarker::Logged(at) => {
                self.logged.insert(at);
                self.unlogged.remove(&at);
            }
        }
    }
}

async fn read_empty_puncture_marker(store: &UnitStore, key: &ObjectKey, label: &str) -> Result<bool> {
    match store.read_object(key, ObjectRead::Whole).await {
        Ok(bytes) if bytes.is_empty() => Ok(true),
        Ok(_) => Err(corrupt(format!("{label} {} carries unexpected body bytes", key.as_str()))),
        Err(rtdb_unit_contract::error::Error::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// The positions of `issuer`'s erases whose swap punctured and whose `Punctured` `database`'s log does not yet carry.
/// Lists `punctured/<issuer>/` only to nominate keys, decodes every key through the typed codec (aborting on any
/// malformed or extra-segment key), opens every base unit and every sibling unit naming `database` through the store's
/// opening read, passes over other databases' siblings unopened, and fails closed on any decode or opening error.
pub async fn unlogged_punctures(store: &UnitStore, domain: &str, issuer: Uuid, database: LoggingDatabase) -> Result<UnloggedPunctures> {
    let directory = punctured_prefix(domain, issuer)?;
    // Complete the listing before opening any marker. An earlier opening error still precedes a later bad name.
    let mut malformed = None;
    let markers = fold_ledger_names(store, &directory, Vec::new(), |markers, key| {
        if malformed.is_none() {
            match PunctureKey::parse(&directory, &key).map(|name| name.asked_by(database)) {
                Ok(Some(marker)) => markers.push((key, marker)),
                Ok(None) => {}
                Err(error) => malformed = Some(error),
            }
        }
        Ok(())
    }).await?;
    let mut pending = PendingPunctures::default();
    for (key, marker) in markers.into_value() {
        if read_empty_puncture_marker(store, &key, marker.label()).await? { pending.record(marker); }
    }
    if let Some(error) = malformed { return Err(error); }
    Ok(UnloggedPunctures(pending.unlogged))
}

/// The erases of one ledger as a deletion takes them.
pub struct ActiveErases {
    /// The entries above the retirement frontier, published or not.
    pub listed: rtdb_blob::Listing<Vec<u64>>,
    /// The newest erase that the ledger retired. It and every erase below it have finished.
    pub retired: Option<u64>,
    /// Why a reader refuses the ledger: it lacks an entry that its mark counts, its mark was lost, or its only entry is
    /// damaged under a mark at no position, so that nobody can tell whether the mark was lost. Then an erase above
    /// the frontier that `listed` does not name can still be owed. Where this is `None`, such an erase has finished.
    pub short: Option<Anomaly>,
}

/// The listing is sorted and still includes repeats, which count when checking for a gap.
fn keep_above(mut positions: Vec<u64>, retired: Option<u64>) -> Vec<u64> {
    if let Some(through) = retired {
        let end = positions.partition_point(|at| *at <= through);
        positions.drain(..end);
    }
    positions
}

/// Why a reader refuses the ledger that it `read`, where the ledger itself is at fault. Any other error says nothing of it.
fn ledger_fault(read: Result<(Vec<u64>, Option<Relied>)>) -> Result<Option<Anomaly>> {
    match read {
        Ok(_) => Ok(None),
        Err(error) if error.code.is_one_of(&[crate::errors::ERASE_LEDGER, crate::errors::MASKING_MARK_MISSING])
            || FailedRead::of(&error) == FailedRead::Lost => Ok(Some(error)),
        Err(error) => Err(error),
    }
}

/// The active erases of `issuer`, judged against its masking mark as a reader judges them. The mark is read before the
/// listing, so the listing holds each entry that the mark counts. The frontier is the same before and after the listing, so
/// it moves no position out of the answer. A disposal that sweeps the ledger deletes entries under a mark that stays, so its
/// caller has to tell that apart from a loss.
pub async fn active_erases(
    store: &UnitStore, domain: &str, marks: Option<&MaskingMarks>, issuer: Uuid,
) -> Result<ActiveErases> {
    let mark = match marks {
        Some(marks) => Some((marks, marks.read(issuer).await?)),
        None => None,
    };
    let before = retirement::frontier(store, domain, issuer).await?;
    let positions = stored_listing(store, domain, issuer).await?;
    require_frontier(store, domain, issuer, before).await?;
    let retired = retirement::through(before);
    let listed = positions.map(|positions| keep_above(positions, retired));
    let read = match mark {
        Some((marks, mark)) => marks.committed(store, issuer, mark, before, listed.to_vec()).await,
        None => unmarked(issuer, before, listed.to_vec()),
    };
    let short = ledger_fault(read)?;
    Ok(ActiveErases { listed, retired, short })
}

/// Whether the entry at `position` lies between `after` and `through`, and names `table`.
fn names_between(entry: &Entry, table: &TableRef, position: u64, after: u64, through: u64) -> bool {
    limits::position_in_range(position, after, through) && entry.tables.iter().any(|(named, _)| named == table)
}

/// `issuer`'s entry at `position`, which has to be the one with `number`: none before it is missing then.
async fn numbered_entry(store: &UnitStore, domain: &str, issuer: Uuid, position: u64, number: u64) -> Result<Entry> {
    let entry = entry(store, domain, issuer, position).await?;
    if entry.number != number { return Err(gap(issuer, position)); }
    Ok(entry)
}

/// The erases of `issuer` after `after` and before `through` whose entries name `table`. Each entry through `through` is
/// opened, and its number shows that none before it is missing, so this needs no mark. A retired entry owes nothing.
/// Answers `None` where the ledger holds no entry at `through`.
pub async fn naming_table(
    store: &UnitStore, domain: &str, issuer: Uuid, table: &TableRef, after: u64, through: u64,
) -> Result<Option<Vec<u64>>> {
    let (retired, positions) = retained_positions(store, domain, issuer).await?;
    let (mut number, mut newest, mut naming) = (retirement::entries(retired), retirement::through(retired), Vec::new());
    for position in positions.into_iter().take_while(|position| *position <= through) {
        number += 1;
        let entry = numbered_entry(store, domain, issuer, position, number).await?;
        newest = Some(position);
        if names_between(&entry, table, position, after, through) { naming.push(position); }
    }
    Ok((newest >= Some(through)).then_some(naming))
}

/// The retained positions of `issuer`'s entries in `domain`, ascending.
pub async fn listed(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<Vec<u64>> {
    retained_positions(store, domain, issuer).await.map(|(_, positions)| positions)
}

async fn retained_positions(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<(Option<retirement::Retirement>, Vec<u64>)> {
    let retired = retirement::frontier(store, domain, issuer).await?;
    let positions = positions_above(store, domain, issuer, retirement::through(retired)).await?;
    require_frontier(store, domain, issuer, retired).await?;
    Ok((retired, positions))
}

async fn require_frontier(
    store: &UnitStore, domain: &str, issuer: Uuid, before: Option<retirement::Retirement>,
) -> Result<()> {
    if retirement::frontier(store, domain, issuer).await? != before {
        return Err(retirement::erase_retired());
    }
    Ok(())
}

async fn positions_above(store: &UnitStore, domain: &str, issuer: Uuid, retired: Option<u64>) -> Result<Vec<u64>> {
    Ok(keep_above(stored_positions(store, domain, issuer).await?, retired))
}

/// The entries that count of `positions`, ascending: those through the mark. One above it was never acknowledged. The count
/// in the mark, less the entries retired, is how many have to be listed, so no entry is opened to find a missing one.
fn committed_prefix(mut positions: Vec<u64>, issuer: Uuid, mark: MaskingMark, retired: Option<retirement::Retirement>) -> Result<Vec<u64>> {
    let Some(through) = mark.erase else { return Ok(Vec::new()) };
    match counted(&positions, through, mark.entries, retirement::through(retired), retirement::entries(retired)) {
        Counted::First(count) => {
            positions.truncate(count);
            Ok(positions)
        }
        Counted::Retired => Err(retirement::erase_retired()),
        Counted::Missing => Err(short_of(issuer, through)),
    }
}

/// `refused` met an entry of the ledger of `issuer`, under a mark at no position. It keeps its code, and tells an operator
/// what is not known and what to do.
fn unnumbered(issuer: Uuid, position: u64, mut refused: Anomaly) -> Anomaly {
    refused.message = Some(format!(
        "The entry at {position} of the erase ledger of {issuer} cannot be read, and its masking mark is at no position. So nobody can \
         say whether the mark was lost, and no reader of the ledger opens: {refused}. The section \"A first entry that cannot be read\" of \
         dev/architecture/erasure.md says what to do"
    ));
    refused
}

/// How many of the sorted `positions` are not `position`.
fn entries_beside(positions: &[u64], position: u64) -> usize {
    let before = positions.partition_point(|at| *at < position);
    let through = positions.partition_point(|at| *at <= position);
    positions.len() - (through - before)
}

/// Why the entry of `db`'s erase at `position` may not be written under `mark`.
fn unentered(db: Uuid, mark: MaskingMark, position: u64, after: Option<u64>) -> Anomaly {
    if mark.erase.is_none() { missing(Db(db)) } else { skipped(Db(db), position, after) }
}

fn short_of(issuer: Uuid, through: u64) -> Anomaly {
    corrupt(format!("The erase ledger of {issuer} is missing an entry at or below its masking mark {through}"))
}

/// The refusal of every reader of `issuer`'s ledger where it lacks an entry that its mark counts, so that no writer whose
/// chain reaches it can open. `None` says nothing about a mark that was lost: the writer that opens may put it back. No other
/// error of these reads is answered as a lost entry. A database that never erased costs one read. The mark is read before the
/// listing, so the listing holds each entry that the mark counts.
pub async fn lost_entry(store: &UnitStore, domain: &str, marks: &MaskingMarks, issuer: Uuid) -> Result<Option<Anomaly>> {
    let mark = marks.read(issuer).await?;
    if mark.erase.is_none() { return Ok(None); }
    let (retired, positions) = retained_positions(store, domain, issuer).await?;
    let mark = mark.over(retired);
    let Some(through) = mark.erase else { return Ok(None) };
    let (frontier, finished) = (retirement::through(retired), retirement::entries(retired));
    Ok(match counted(&positions, through, mark.entries, frontier, finished) {
        Counted::Missing => Some(short_of(issuer, through)),
        Counted::First(_) | Counted::Retired => None,
    })
}

/// Why the listed entry of `issuer` at `position` cannot be numbered. One that went after it was listed is no reason.
async fn entry_refusal(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Option<Anomaly> {
    match entry(store, domain, issuer, position).await {
        Ok(_) => None,
        Err(error) if FailedRead::of(&error) == FailedRead::Absent => None,
        Err(error) => Some(unnumbered(issuer, position, error)),
    }
}

/// The refusal of every writer whose chain reaches `issuer`'s ledger where its mark is at no position and an entry that it lists
/// cannot be read. Only the numbers of the entries tell whether the mark was lost, so no writer opens before they are read.
/// [`FailedRead::of`] says of the refusal whether a later read can still end it. An error says that the mark or the listing was
/// not read. The mark is read before the listing, and an entry that went after it was listed refuses nothing.
pub async fn unread_entry(store: &UnitStore, domain: &str, marks: &MaskingMarks, issuer: Uuid) -> Result<Option<Anomaly>> {
    if marks.read(issuer).await?.erase.is_some() { return Ok(None); }
    let (_, positions) = retained_positions(store, domain, issuer).await?;
    for position in positions {
        if let Some(refused) = entry_refusal(store, domain, issuer, position).await { return Ok(Some(refused)); }
    }
    Ok(None)
}

/// What a reader without masking marks takes of a ledger: nothing of an empty one. It cannot tell which entries of any other
/// were acknowledged, nor whether one is missing, so it refuses. No writer enters an erase without them either
/// ([`EraseLedger::write`]).
fn unmarked(issuer: Uuid, retired: Option<retirement::Retirement>, positions: Vec<u64>) -> Result<(Vec<u64>, Option<Relied>)> {
    if positions.is_empty() && retired.is_none() { Ok((positions, None)) } else { Err(unconfigured(Db(issuer))) }
}

/// The refusal of a process without the domain's masking marks. It can publish no erase, so it commits none.
pub fn unmarked_domain(database: Uuid) -> Anomaly { unconfigured(Db(database)) }

/// The erases of `issuer` that a process without masking marks may purge: none, or it refuses.
pub async fn unmarked_positions(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<Vec<u64>> {
    let (retired, positions) = retained_positions(store, domain, issuer).await?;
    Ok(unmarked(issuer, retired, positions)?.0)
}

/// What the log's record of an erase says and its standing entry must say too, whoever sealed it.
#[derive(Clone, Copy)]
pub struct Issued<'a> {
    pub time: Timestamp,
    /// The record's erase operations.
    pub ordinals: &'a BTreeSet<u32>,
    /// The digests of the units it closed.
    pub units: &'a [[u8; 32]],
    /// The family erases it resolves, each by issuer and position.
    pub resolves: &'a [([u8; 16], u64)],
    /// Whether later entries name its rows.
    pub rows_owed: bool,
    /// The erase by unit whose rows it names in part.
    pub part_of: Option<([u8; 16], u64)>,
    pub rows: Rows<'a>,
}

/// What an erase names in the pages of its entry.
#[derive(Clone, Copy)]
pub struct Rows<'a> {
    /// Each subject with its erase's event ordinal. One erased twice in the transaction keeps the later.
    pub erased: &'a [(TableRef, Iid, u64)],
    /// Each version an erase by unit erased exactly, by its system time and event ordinal.
    pub versions: &'a [(TableRef, Iid, EraseMark)],
    /// The place of each erased row, by its keyed digest.
    pub places: &'a BTreeSet<(TableRef, Iid)>,
}

impl Rows<'_> {
    /// An erase that reached no version.
    pub const NONE: Rows<'static> = Rows { erased: &[], versions: &[], places: &BTreeSet::new() };
}

/// `items` ascending and each once, as an entry holds them.
fn each_once<T: Ord + Copy>(items: &[T]) -> Vec<T> {
    let mut ordered = items.to_vec();
    ordered.sort_unstable();
    ordered.dedup();
    ordered
}

/// What an erase names in one table: whole subjects with their ordinals, exact versions and places.
type TableRows = (BTreeMap<Iid, u64>, BTreeSet<(Iid, EraseMark)>, BTreeSet<Iid>);

/// One ordinal per whole subject, regardless of record order.
/// The issued record lends its table keys, so cloning a key here copies only a reference.
fn keep_latest_ordinal<K: Ord + Clone>(by_table: &mut BTreeMap<K, TableRows>, table: &K, iid: &Iid, ordinal: &u64) {
    let latest = by_table.entry(table.clone()).or_default().0.entry(*iid).or_insert(*ordinal);
    *latest = (*latest).max(*ordinal);
}

fn rows_by_table(rows: Rows<'_>) -> BTreeMap<&TableRef, TableRows> {
    let mut by_table: BTreeMap<&TableRef, TableRows> = BTreeMap::new();
    for (table, iid, ordinal) in rows.erased {
        keep_latest_ordinal(&mut by_table, &table, iid, ordinal);
    }
    for (table, iid, version) in rows.versions {
        by_table.entry(table).or_default().1.insert((*iid, *version));
    }
    for (table, place) in rows.places {
        by_table.entry(table).or_default().2.insert(*place);
    }
    by_table
}

/// One digest for each table and all that `rows` name in it, whatever pages held them. Equal digests stand for equal rows.
/// No digest is stored: one program forms both sides of a comparison.
fn table_digests<K: std::borrow::Borrow<TableRef>>(rows: &BTreeMap<K, TableRows>) -> Vec<[u8; 32]> {
    rows.iter().map(|(table, rows)| table_digest(table.borrow(), rows)).collect()
}

/// Each name and each kind of rows follows its length, so no two contents give one text.
fn table_digest(table: &TableRef, (whole, exact, places): &TableRows) -> [u8; 32] {
    let mut hash = Sha256::new();
    for name in [&table.schema, &table.table] {
        hash.update((name.len() as u64).to_be_bytes());
        hash.update(name.as_bytes());
    }
    hash_whole(&mut hash, whole);
    hash_exact(&mut hash, exact);
    hash_places(&mut hash, places);
    hash.finalize().into()
}

fn hash_whole(hash: &mut Sha256, whole: &BTreeMap<Iid, u64>) {
    hash.update((whole.len() as u64).to_be_bytes());
    for (iid, ordinal) in whole {
        hash.update(iid.0);
        hash.update(ordinal.to_be_bytes());
    }
}

fn hash_exact(hash: &mut Sha256, exact: &BTreeSet<(Iid, EraseMark)>) {
    hash.update((exact.len() as u64).to_be_bytes());
    for (iid, version) in exact {
        hash.update(iid.0);
        hash.update(version.time.0.to_be_bytes());
        hash.update(version.version.to_be_bytes());
        hash.update(version.ordinal.to_be_bytes());
    }
}

fn hash_places(hash: &mut Sha256, places: &BTreeSet<Iid>) {
    hash.update((places.len() as u64).to_be_bytes());
    for place in places { hash.update(place.0); }
}

fn require_issued_entry(issued: Issued<'_>, written: &Entry) -> Result<()> {
    if !crate::operations::same(issued.time, issued.ordinals, written.t_e, &written.erase_ordinals) {
        return Err(corrupt("The sealed erase differs from its committed time or operation ordinals"));
    }
    if !limits::subjects_step(
        closes_the_record(&each_once(issued.units), &written.units),
        same_resolutions(&each_once(issued.resolves), &written.resolves),
    ) {
        return Err(corrupt("The sealed erase differs from the units or the family erases of its committed record"));
    }
    let part = |(db, at)| (u128::from_be_bytes(db), at);
    if !limits::same_continuation(issued.rows_owed, written.rows_owed, issued.part_of.map(part), written.part_of.map(part)) {
        return Err(corrupt("The sealed erase and its committed record differ in what later entries name"));
    }
    Ok(())
}

/// The keys of the `written` entry at `position` and of its pages, and what the pages name in each table.
async fn standing_rows(
    units: &UnitStore, domain: &str, issuer: Uuid, position: u64, written: &Entry,
) -> Result<(Vec<ObjectKey>, BTreeMap<TableRef, TableRows>)> {
    let mut keys = vec![entry_key(domain, issuer, position)?];
    let mut standing: BTreeMap<TableRef, TableRows> = BTreeMap::new();
    for (index, (table, pages)) in written.tables.iter().enumerate() {
        let (whole, exact, places) = standing.entry(table.clone()).or_default();
        for number in 0..*pages {
            let key = page_key(domain, issuer, position, written.page_set, index, number)?;
            let read = open_page(&units.read_object(&key, ObjectRead::Whole).await.map_err(unopened_page)?)?;
            whole.extend(read.whole);
            exact.extend(read.exact);
            places.extend(read.places);
            keys.push(key);
        }
    }
    Ok((keys, standing))
}

/// Publishes the keys of a written entry and answers its number in the ledger. Refused where the entry or a page of it says
/// anything else than the record: a descendant reads nothing but them, so a row they lack would come back there. The pages are
/// read as a descendant reads them, and only what they say counts. So a program that splits, orders or encodes pages in
/// another way still marks an erase that an older one stored.
async fn publish_entry_keys(
    units: &UnitStore, domain: &str, issuer: Uuid, position: u64, issued: Issued<'_>,
) -> Result<u64> {
    let written = entry(units, domain, issuer, position).await?;
    require_issued_entry(issued, &written)?;
    let (keys, standing) = standing_rows(units, domain, issuer, position, &written).await?;
    if !closes_the_record(&table_digests(&rows_by_table(issued.rows)), &table_digests(&standing)) {
        return Err(corrupt("The pages of the sealed erase name other rows than its committed record"));
    }
    units.publish_erase_closure(keys).await?;
    Ok(written.number)
}

/// The entries of one member's ledger that name the rows an erase by unit ended in its own history.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Resolution {
    /// The entries that name some of the rows, ascending, each before `last`.
    pub parts: Vec<u64>,
    /// The entry that resolves the erase, `None` until it is written.
    pub last: Option<u64>,
}

impl Resolution {
    /// Every entry of a finished resolution, ascending.
    pub fn entries(&self) -> Option<impl Iterator<Item = u64> + '_> {
        self.last.map(|last| self.parts.iter().copied().chain([last]))
    }
}

/// `member`'s entries that name the rows of its own history which the erase by unit `issuer` issued at `position` ended.
/// The erase's own entry is none of them.
pub async fn resolution(store: &UnitStore, domain: &str, member: Uuid, issuer: Uuid, position: u64) -> Result<Resolution> {
    retirement::require_entry(store, domain, issuer, position).await?;
    let erase = (*issuer.as_bytes(), position);
    let before = retirement::frontier(store, domain, member).await?;
    let resolved = async {
        let mut found = Resolution::default();
        for at in positions_above(store, domain, member, before.map(|record| record.through)).await? {
            let entry = open_entry(store, domain, member, at).await?;
            if entry.part_of == Some(erase) { found.parts.push(at); }
            if entry.resolves.contains(&erase) {
                found.last = Some(at);
                break;
            }
        }
        Ok(found)
    }.await;
    // The head fences the ordered scan and every entry it opened, even when a read failed.
    require_frontier(store, domain, member, before).await?;
    retirement::require_entry(store, domain, issuer, position).await?;
    resolved
}

/// Opens an entry for a scan whose caller fences retirement across the whole read.
async fn open_entry(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<Entry> {
    let bytes = store.read_object(&entry_key(domain, issuer, position)?, ObjectRead::Whole).await?;
    decode_entry(&bytes)
}

/// One page of an entry's subjects, each with its erase's event ordinal, and its exact versions.
async fn page(store: &UnitStore, domain: &str, issuer: Uuid, position: u64, set: u32, table: usize, page: u32) -> Result<PageSubjects> {
    open_page(&store.read_object(&page_key(domain, issuer, position, set, table, page)?, ObjectRead::Whole).await?)
}

/// A page that is lost or damaged is a fault of the ledger, which no retry ends. Any other error keeps its own code.
fn unopened_page(error: rtdb_unit_contract::error::Error) -> Anomaly {
    use rtdb_unit_contract::error::Error;
    match error {
        Error::MissingObject(_) | Error::CorruptUnit { .. } | Error::KeyPunctured { .. } | Error::UnitKeyMissing { .. } => {
            corrupt(format!("A page of the sealed erase does not open: {error}"))
        }
        error => error.into(),
    }
}

fn open_page(bytes: &[u8]) -> Result<PageSubjects> {
    let Page { subjects, versions, places } = rtdb_storage_encoding::cbor_record::decode(tagged(PAGE, bytes)?).map_err(corrupt)?;
    Ok(PageSubjects {
        whole: subjects.into_iter().map(|(iid, ordinal)| (Iid(iid), ordinal)).collect(),
        exact: versions.into_iter().map(|(iid, time, version, ordinal)| (Iid(iid), EraseMark { time: Timestamp(time), version, ordinal })).collect(),
        places: places.into_iter().map(Iid).collect(),
    })
}

/// Visit an entry's pages once.
/// The caller keeps its projection private until the closing retirement check, which also takes precedence over a failed page read.
async fn read_entry_pages(
    store: &UnitStore, domain: &str, issuer: Uuid, position: u64, mut visit: impl FnMut(&TableRef, PageSubjects),
) -> Result<()> {
    retirement::require_entry(store, domain, issuer, position).await?;
    let read = async {
        let entry = open_entry(store, domain, issuer, position).await?;
        for (index, (table, pages)) in entry.tables.iter().enumerate() {
            for number in 0..*pages {
                let page = page(store, domain, issuer, position, entry.page_set, index, number).await?;
                visit(table, page);
            }
        }
        Ok(())
    }.await;
    retirement::require_entry(store, domain, issuer, position).await?;
    read
}

/// The place of each row `issuer`'s erase at `position` names, by its table and keyed digest
/// ([`rtdb_keys::lineage::ErasedPlaces`]).
pub async fn places(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<BTreeSet<(TableRef, Iid)>> {
    let mut places = BTreeSet::new();
    read_entry_pages(store, domain, issuer, position, |table, page| {
        places.extend(page.places.into_iter().map(|place| (table.clone(), place)));
    }).await?;
    Ok(places)
}

/// Image review needs the union of whole and exact row names, independently of the recorded places.
/// Keep one table name per group while reading the parts, even for an erase with many versions of one row.
#[derive(Default)]
struct ErasedNames {
    places: BTreeMap<TableRef, BTreeSet<Iid>>,
    rows: BTreeMap<TableRef, BTreeSet<Iid>>,
}

impl ErasedNames {
    fn gather_names(&mut self, table: &TableRef, page: PageSubjects) {
        let PageSubjects { whole, exact, places } = page;
        if !places.is_empty() { self.places.entry(table.clone()).or_default().extend(places); }
        if !whole.is_empty() || !exact.is_empty() {
            self.rows.entry(table.clone()).or_default().extend(
                whole.into_iter().map(|(iid, _)| iid).chain(exact.into_iter().map(|(iid, _)| iid)),
            );
        }
    }
}

fn grouped_names(groups: BTreeMap<TableRef, BTreeSet<Iid>>) -> impl Iterator<Item = (TableRef, Iid)> {
    groups.into_iter().flat_map(|(table, names)| names.into_iter().map(move |iid| (table.clone(), iid)))
}

/// The places and row names of all the entries of a resolved erase, under the member's lineage keys.
/// An unreadable or retired part refuses the entire projection.
pub async fn named_rows_and_places(
    store: &UnitStore, domain: &str, entries: &[(Uuid, u64)], keys: LineageKeys,
) -> Result<ErasedPlaces> {
    let mut names = ErasedNames::default();
    for &(issuer, position) in entries {
        read_entry_pages(store, domain, issuer, position, |table, page| names.gather_names(table, page)).await?;
    }
    Ok(ErasedPlaces::of(keys.clone(), grouped_names(names.places)).with_rows(ErasedRows::of(keys, grouped_names(names.rows))))
}

/// Every subject of `issuer`'s erase at `position`, with its admission time: the iids its entry names, each with its
/// erase's ordinal.
pub async fn subjects(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<(Entry, ErasedSubjects)> {
    retirement::require_entry(store, domain, issuer, position).await?;
    let read = open_subjects(store, domain, issuer, position).await;
    retirement::require_entry(store, domain, issuer, position).await?;
    read
}

/// Opens an entry and its pages for a scan whose caller fences retirement across the whole read.
async fn open_subjects(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<(Entry, ErasedSubjects)> {
    open_subjects_of(store, domain, issuer, position, None).await
}

/// Whether the pages of `table` are read. Without a choice every table is.
fn is_wanted(wanted: Option<&BTreeSet<TableRef>>, table: &TableRef) -> bool { wanted.is_none_or(|wanted| wanted.contains(table)) }

/// Adds what one page names in `table` to the subjects read so far.
fn gather_subjects(
    table: &TableRef, page: PageSubjects, tables: &mut BTreeMap<TableRef, BTreeMap<Iid, u64>>,
    versions: &mut BTreeMap<TableRef, BTreeMap<Iid, BTreeSet<EraseMark>>>,
) {
    let PageSubjects { whole, exact, .. } = page;
    if !whole.is_empty() { tables.entry(table.clone()).or_default().extend(whole); }
    if !exact.is_empty() {
        let rows = versions.entry(table.clone()).or_default();
        for (iid, version) in exact { rows.entry(iid).or_default().insert(version); }
    }
}

/// [`open_subjects`] with the pages of `wanted` alone, or of every table.
async fn open_subjects_of(
    store: &UnitStore, domain: &str, issuer: Uuid, position: u64, wanted: Option<&BTreeSet<TableRef>>,
) -> Result<(Entry, ErasedSubjects)> {
    let entry = open_entry(store, domain, issuer, position).await?;
    let mut tables: BTreeMap<TableRef, BTreeMap<Iid, u64>> = BTreeMap::new();
    let mut versions: BTreeMap<TableRef, BTreeMap<Iid, BTreeSet<EraseMark>>> = BTreeMap::new();
    for (index, (table, pages)) in entry.tables.iter().enumerate() {
        if !is_wanted(wanted, table) { continue; }
        for number in 0..*pages {
            let page = page(store, domain, issuer, position, entry.page_set, index, number).await?;
            gather_subjects(table, page, &mut tables, &mut versions);
        }
    }
    let subjects = ErasedSubjects { t_e: entry.t_e, version: position, tables, versions };
    Ok((entry, subjects))
}

/// Writes `issuer`'s entry for its erase at `position` through `sealing`, a writer under a publication keyring of the
/// issuer's fork family; the pages go first, so that a listed entry is complete. A retry of one program rewrites the same bytes, and a
/// writer that races another to the entry adopts the one sealed first, its own bound and scope unwritten.
/// `erased` names each subject with its erase's event ordinal; a subject erased twice in the transaction keeps the
/// later. `versions` names each version an erase by unit erased exactly, by its system time and event ordinal.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn write(
    sealing: &UnitStore, domain: &str, issuer: Uuid, position: u64, t_e: Timestamp, erase_by: Timestamp,
    erased: &[(TableRef, Iid, u64)], versions: &[(TableRef, Iid, EraseMark)], units: &[[u8; 32]],
    resolves: &[([u8; 16], u64)], scope: &[Uuid], inflight: EraseInflight,
) -> Result<()> {
    let number = 1 + listed(sealing, domain, issuer).await?.into_iter().filter(|&at| at < position).count() as u64;
    write_entry(
        sealing, domain, issuer, position, number, t_e, erase_by, erased, versions, &BTreeSet::new(), units, resolves, scope,
        inflight, BTreeSet::new(), BTreeSet::new(), false, None,
    ).await
}

/// The pages of one entry as this program splits, orders and encodes them.
struct FormedPages {
    /// Each table with the number of its pages, as the entry names them.
    tables: Vec<(TableRef, u32)>,
    /// Each page by the index of its table and its number there.
    pages: Vec<(usize, u32, Bytes)>,
}

/// Count the pages before encoding, but materialize only the next page's rows.
/// A conflicting page set needs the encoded bytes again, never the source rows.
fn ledger_chunks<T>(mut rows: impl ExactSizeIterator<Item = T>) -> impl ExactSizeIterator<Item = Vec<T>> {
    (0..rows.len().div_ceil(LEDGER_PAGE_SUBJECTS)).map(move |_| rows.by_ref().take(LEDGER_PAGE_SUBJECTS).collect::<Vec<_>>())
}

fn form_pages(rows: Rows<'_>) -> Result<FormedPages> {
    let grouped = rows_by_table(rows);
    let mut formed = FormedPages { tables: Vec::with_capacity(grouped.len()), pages: Vec::new() };
    for (index, (table, (subjects, exact, places))) in grouped.into_iter().enumerate() {
        let subjects = ledger_chunks(subjects.into_iter().map(|(iid, ordinal)| (iid.0, ordinal)));
        let exact = ledger_chunks(exact.into_iter().map(|(iid, version)| (iid.0, version.time.0, version.version, version.ordinal)));
        let places = ledger_chunks(places.into_iter().map(|place| place.0));
        let count = u32::try_from(subjects.len() + exact.len() + places.len()).map_err(corrupt)?;
        let pages = subjects.map(|subjects| Page { subjects, versions: Vec::new(), places: Vec::new() })
            .chain(exact.map(|versions| Page { subjects: Vec::new(), versions, places: Vec::new() }))
            .chain(places.map(|places| Page { subjects: Vec::new(), versions: Vec::new(), places }));
        formed.pages.reserve(count as usize);
        for (number, page) in (0..count).zip(pages) {
            let mut bytes = PAGE.to_vec();
            ciborium::into_writer(&page, &mut bytes).map_err(corrupt)?;
            formed.pages.push((index, number, Bytes::from(bytes)));
        }
        formed.tables.push((table.clone(), count));
    }
    Ok(formed)
}

/// Stores `pages` under the names of `set`. Answers `false` where one of the names holds another page.
async fn store_set(
    sealing: &UnitStore, domain: &str, issuer: Uuid, position: u64, set: u32, pages: &[(usize, u32, Bytes)],
) -> Result<bool> {
    for (table, page, bytes) in pages {
        let key = page_key(domain, issuer, position, set, *table, *page)?;
        match put_unit(sealing, key.clone(), bytes.clone()).await {
            Ok(()) => {}
            Err(error) if sealing.holds_another_unit(&key, &error).await? => return Ok(false),
            Err(error) => return Err(error.into()),
        }
    }
    Ok(true)
}

/// Stores `pages` in the first set of names that holds no other page, and answers that set. A page without an entry belongs
/// to nobody: a writer that stopped before its entry left it, and a program that forms pages in another way finds it. Its name
/// is create-only, so this writer takes the next set and leaves it. Each set that is passed over holds a stored page, so the
/// search ends.
async fn store_pages(sealing: &UnitStore, domain: &str, issuer: Uuid, position: u64, pages: &[(usize, u32, Bytes)]) -> Result<u32> {
    let mut set = 0u32;
    while !store_set(sealing, domain, issuer, position, set, pages).await? {
        set = set.checked_add(1).ok_or_else(|| corrupt("The erase has no free set of page names"))?;
    }
    Ok(set)
}

/// Writes an entry that closes `units` and names no row.
#[cfg(test)]
pub(crate) async fn enter_units(
    sealing: &UnitStore, domain: &str, issuer: Uuid, position: u64, number: u64, units: &[[u8; 32]],
) -> Result<()> {
    write_entry(
        sealing, domain, issuer, position, number, Timestamp(60), Timestamp(95), &[], &[], &BTreeSet::new(), units, &[], &[issuer],
        EraseInflight::DEFAULT, BTreeSet::new(), BTreeSet::new(), false, None,
    ).await
}

/// Writes the exact entry and its subject pages.
#[allow(clippy::too_many_arguments)]
async fn write_entry(
    sealing: &UnitStore, domain: &str, issuer: Uuid, position: u64, number: u64, t_e: Timestamp, erase_by: Timestamp,
    erased: &[(TableRef, Iid, u64)], versions: &[(TableRef, Iid, EraseMark)], places: &BTreeSet<(TableRef, Iid)>, units: &[[u8; 32]],
    resolves: &[([u8; 16], u64)], scope: &[Uuid], inflight: EraseInflight,
    kept_totals: BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
    erase_ordinals: BTreeSet<u32>, rows_owed: bool, part_of: Option<([u8; 16], u64)>,
) -> Result<()> {
    let FormedPages { tables, pages } = form_pages(Rows { erased, versions, places })?;
    let page_set = store_pages(sealing, domain, issuer, position, &pages).await?;
    let mut bytes = ENTRY.to_vec();
    let scope = scope.iter().map(|database| *database.as_bytes()).collect();
    let inflight_micros = u64::try_from(inflight.duration().as_micros()).map_err(corrupt)?;
    let units = each_once(units);
    let resolves = each_once(resolves);
    ciborium::into_writer(&Entry {
        number, tables, t_e, erase_by, scope, recovery_bucket: sealing.recovery_bucket().map(str::to_owned), inflight_micros, units, resolves, erase_ordinals,
        kept_totals, page_set, rows_owed, part_of,
    }, &mut bytes).map_err(corrupt)?;
    match put_unit(sealing, entry_key(domain, issuer, position)?, Bytes::from(bytes)).await {
        // The entry is create-only: one a racing writer sealed first stands, and every read takes its bound and scope.
        Ok(()) | Err(rtdb_unit_contract::error::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The entry an erase owes, as the committed record its writer folded names it: the ledger entry is a function of
/// that record (pass D §3.4).
pub struct OwedEntry<'a> {
    pub erase_ordinals: BTreeSet<u32>,
    pub position: u64,
    pub t_e: Timestamp,
    pub erase_by: Timestamp,
    pub erased: &'a [(TableRef, Iid, u64)],
    pub versions: &'a [(TableRef, Iid, EraseMark)],
    /// The place of each erased row, by its keyed digest.
    pub places: &'a BTreeSet<(TableRef, Iid)>,
    /// The digests of the units an erase by unit closed.
    pub units: &'a [[u8; 32]],
    /// The erase before this one that the log owed an entry, which the masking mark has to have reached.
    pub after: Option<u64>,
    /// The family erases a member's resolution resolves, each by issuer and position.
    pub resolves: &'a [([u8; 16], u64)],
    /// Whether later entries name the rows of this erase by unit.
    pub rows_owed: bool,
    /// The erase by unit whose rows this entry names in part, by issuer and position.
    pub part_of: Option<([u8; 16], u64)>,
    /// The issuer and every descendant registered before the custody scan.
    pub scope: Vec<Uuid>,
    pub inflight: EraseInflight,
}

/// Passive: the single writer of one database's erase ledger (pass D §2 `EraseLedger`): its entries, their keys'
/// publication and its masking mark. Only the database's writer holds one, and it completes every call on the
/// caller's coroutine.
#[derive(Clone)]
pub struct EraseLedger {
    /// What the writer reads its ledger through.
    store: Arc<UnitStore>,
    /// What publishes the keys its entries were sealed under.
    units: rtdb_unit_store::unit_store::UnitStore,
    domain: String,
    database: Uuid,
    marks: Option<MaskingMarks>,
    /// The mark that this ledger puts back, and where the log proves it stood.
    lost: Option<Arc<(LostMark, ProvedMark)>>,
}

/// Adds what one family erase owed from birth hides.
fn close_birth(masks: &mut LineageErasures, closure: &AppliedClosure) -> Result<()> {
    let erase = &closure.erase;
    if erase.units.is_empty() {
        return Err(corrupt("A family erase owed from birth closes no unit"));
    }
    let deadline = EraseInflight::recorded(Duration::from_micros(erase.inflight_micros))?.deadline(erase.t_e);
    masks.record_inflight_until(erase.t_e, deadline);
    masks.close_units(erase.units.iter().copied(), deadline);
    masks.due_units(erase.units.iter().copied(), erase.erase_by);
    masks.issue_family(closure.issuer.into_bytes(), closure.position, erase.erase_by, erase.units.iter().copied());
    Ok(())
}

/// What the family erases `owed` from birth hide: every unit they close, until a member resolves each in its own history.
pub fn birth_masks(owed: &[AppliedClosure]) -> Result<LineageErasures> {
    let mut masks = LineageErasures::default();
    for closure in owed { close_birth(&mut masks, closure)?; }
    Ok(masks)
}

impl EraseLedger {
    pub fn new(
        store: Arc<UnitStore>, units: rtdb_unit_store::unit_store::UnitStore, domain: String, database: Uuid,
        marks: Option<MaskingMarks>,
    ) -> Self {
        Self { store, units, domain, database, marks, lost: None }
    }

    /// This ledger while its mark is lost. The erase that `proved` still owes can be entered and published through it, and
    /// its mark goes back with that.
    pub fn over_lost_mark(self, lost: LostMark, proved: ProvedMark) -> Self {
        Self { lost: Some(Arc::new((lost, proved))), ..self }
    }

    /// Puts the lost mark back where nothing is owed.
    pub async fn put_mark_back(&self) -> Result<()> {
        if let (Some(marks), Some(lost)) = (&self.marks, &self.lost) {
            // Whoever changed the register meanwhile closed it or put a mark back, and the caller reads it again.
            marks.restore(&lost.0, lost.1).await?;
        }
        Ok(())
    }

    /// The positions of the database's written entries, ascending.
    pub async fn listed(&self) -> Result<Vec<u64>> {
        listed(self.store.as_ref(), &self.domain, self.database).await
    }

    /// Only a new proposal needs a walk. A winner already freezes its own
    /// scope, even when the create reply was lost before key publication.
    /// The caller still owes publication and must hold the committed notice.
    pub async fn scope_to_seal(&self, position: u64) -> Result<Option<Vec<Uuid>>> {
        // An entry that was shipped before it was lost comes back as it was, because its copy refuses any other bytes.
        if written_entry(&self.store, &self.domain, self.database, position).await?.is_some()
            || self.store.restore_from_recovery(&entry_key(&self.domain, self.database, position)?).await?
        {
            return Ok(None);
        }
        let descendants = rtdb_unit_store::lineage::descendants(&self.store, self.database).await?;
        Ok(Some(std::iter::once(self.database).chain(descendants).collect()))
    }

    /// Which entry of the ledger the erase at `position` takes, `None` where it has to be written already. A lost mark admits only
    /// the erase that its proof owes.
    async fn entry_number(&self, position: u64, after: Option<u64>) -> Result<Option<u64>> {
        let Some(marks) = &self.marks else { return Err(unconfigured(Db(self.database))) };
        match &self.lost {
            Some(lost) if !limits::owes_entry(lost.1.owes(), position) => Err(missing(Db(self.database))),
            Some(lost) => Ok(Some(lost.0.number_of(position))),
            None => marks.open(&self.store, self.database, position, after).await,
        }
    }

    /// Refuses unless the entry that the mark passed stands.
    async fn require_written(&self, position: u64, after: Option<u64>) -> Result<()> {
        match written_entry(&self.store, &self.domain, self.database, position).await? {
            Some(_) => Ok(()),
            None => Err(skipped(Db(self.database), position, after)),
        }
    }

    /// Writes `owed` through `sealing`, a writer under a publication keyring of the database's fork family; a retry
    /// rewrites the same entry, and one a racing writer sealed first stands.
    pub async fn write(&self, sealing: &UnitStore, owed: OwedEntry<'_>) -> Result<()> {
        self.write_with_kept_totals(sealing, owed, BTreeSet::new()).await
    }

    /// Seals the applied carry confirmations in the same entry as the erase. Without masking marks no erase is entered: no
    /// reader could tell its ledger from one that lost an entry, so its caller gets no acknowledgement.
    pub async fn write_with_kept_totals(
        &self, sealing: &UnitStore, owed: OwedEntry<'_>,
        kept_totals: BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
    ) -> Result<()> {
        retirement::require_entry(&self.store, &self.domain, self.database, owed.position).await?;
        let Some(number) = self.entry_number(owed.position, owed.after).await? else {
            return self.require_written(owed.position, owed.after).await;
        };
        write_entry(
            sealing, &self.domain, self.database, owed.position, number, owed.t_e, owed.erase_by, owed.erased, owed.versions, owed.places, owed.units,
            owed.resolves, &owed.scope, owed.inflight, kept_totals, owed.erase_ordinals,
            owed.rows_owed, owed.part_of,
        ).await
    }

    /// The page `key` as the store holds it now, `None` where it was lost.
    async fn stored_page(&self, key: &ObjectKey) -> Result<Option<Bytes>> {
        match self.store.read_object(key, ObjectRead::Fresh).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(rtdb_unit_contract::error::Error::MissingObject(_)) => Ok(None),
            Err(error) => Err(unopened_page(error)),
        }
    }

    /// Whether the page `key` stands, if need be from its recovery copy.
    async fn restore_page(&self, position: u64, key: ObjectKey) -> Result<bool> {
        if self.stored_page(&key).await?.is_some() { return Ok(true); }
        let back = self.store.restore_from_recovery(&key).await.map_err(unopened_page)?;
        if back { tracing::warn!(database = %self.database, position, page = %key, "A page of an erase that is not marked yet was lost and came back from its recovery copy"); }
        Ok(back)
    }

    /// Puts back each page that the standing entry at `position` names and the store lost, while the erase still owes its mark
    /// and its record is at hand. A page that was shipped comes back from its recovery copy, whose bytes no new seal repeats.
    /// Any other is sealed anew from the record, and only where this program forms the pages as the entry's writer did: another
    /// page in the place of the lost one would stand in the way of its own copy.
    pub async fn put_lost_pages_back(&self, sealing: &UnitStore, position: u64, rows: Rows<'_>) -> Result<()> {
        let standing = entry(&self.store, &self.domain, self.database, position).await?;
        let mut without_copy = false;
        for (table, (_, pages)) in standing.tables.iter().enumerate() {
            for page in 0..*pages {
                let key = page_key(&self.domain, self.database, position, standing.page_set, table, page)?;
                without_copy |= !self.restore_page(position, key).await?;
            }
        }
        if !without_copy { return Ok(()); }
        let formed = form_pages(rows)?;
        self.reseal_formed_pages(sealing, position, &standing, formed).await
    }

    /// The `formed` pages that the store lost, `None` where one that stands is another page than the formed one.
    async fn lost_pages(&self, position: u64, page_set: u32, formed: Vec<(usize, u32, Bytes)>) -> Result<Option<Vec<(ObjectKey, Bytes)>>> {
        let mut lost = Vec::new();
        for (table, page, bytes) in formed {
            let key = page_key(&self.domain, self.database, position, page_set, table, page)?;
            match limits::formed_page(self.stored_page(&key).await?.map(|stored| stored == bytes)) {
                FormedPage::Stands => {}
                FormedPage::Foreign => return Ok(None),
                FormedPage::Reseal => lost.push((key, bytes)),
            }
        }
        Ok(Some(lost))
    }

    async fn reseal_formed_pages(
        &self, sealing: &UnitStore, position: u64, standing: &Entry, formed: FormedPages,
    ) -> Result<()> {
        if formed.tables != standing.tables { return Ok(()); }
        let Some(lost) = self.lost_pages(position, standing.page_set, formed.pages).await? else { return Ok(()) };
        for (key, bytes) in lost {
            tracing::warn!(database = %self.database, position, page = %key, "A page of an erase that is not marked yet was lost, and its writer puts it back");
            put_unit(sealing, key, bytes).await?;
        }
        Ok(())
    }

    /// The standing entry must say what the record of the folded erase says, even if another publisher sealed it.
    /// Publish that entry's own keys before raising and reading the masking mark.
    /// `after` is the erase before this one in the log, which the mark must have reached.
    pub async fn publish_and_mark(
        &self, position: u64, after: Option<u64>, issued: Issued<'_>,
    ) -> Result<u64> {
        let number = publish_entry_keys(&self.units, &self.domain, self.database, position, issued).await?;
        let marks = self.marks.as_ref().ok_or_else(|| unconfigured(Db(self.database)))?;
        let back = match self.lost.as_ref().and_then(|lost| Some((&lost.0, lost.1.finished(position)?))) {
            Some((lost, proved)) => marks.restore(lost, proved).await?,
            None => false,
        };
        if !back { marks.raise(self.database, position, after, number).await?; }
        marks.read(self.database).await?.erase.filter(|&at| at >= position)
            .ok_or_else(|| corrupt("The masking mark omitted the published erase"))
    }

    /// Prepare the gated E4 seal for this issuer's published ledger entry.
    /// Read the create-only winner so racing writes cannot change the effect the family head commits.
    /// The caller retains the preparation until the family witness settles its exact revision.
    pub async fn prepare_family_erase_seal(
        &self, active: &EraseActivation, heads: &FamilyHeads, material: &dyn SealMaterial, group: AppendGroup,
        position: Version, sources: BTreeSet<SourceIssuance>,
    ) -> std::result::Result<SealPreparation, SealRefusal> {
        if !limits::seal_group_valid(group.database.uuid() == self.database, position.0) {
            return Err(SealRefusal::InvalidGroup);
        }
        let entry = match &self.marks {
            Some(marks) => marks.committed_entry(&self.store, self.database, position.0).await,
            None => Err(unconfigured(Db(self.database))),
        }.map_err(SealRefusal::AuthorityUnavailable)?.ok_or(SealRefusal::InvalidGroup)?;
        let erase = entry.family_erase(position).map_err(SealRefusal::AuthorityUnavailable)?
            .ok_or(SealRefusal::InvalidGroup)?;
        let family = FamilyAddress {
            domain: StorageDomain::new(self.domain.as_str()).map_err(SealRefusal::AuthorityUnavailable)?,
            founder: rtdb_unit_store::birth_records::lineage_of(&self.store, self.database)
                .await.map_err(SealRefusal::AuthorityUnavailable)?,
        };
        heads.prepare_erase_seal(active, &family, material, group, sources, Some(erase)).await
    }

    /// Fresh evidence that no ledger of the captured chain has advanced, independent of any ancestor mark lease.
    /// Without masking marks, every ledger is listed again and has to be empty.
    pub fn exact_masking(self, mark: Arc<LedgerMark>) -> Arc<dyn ExactMasking> {
        Arc::new(ExactMaskWitness { ledger: self, mark })
    }
}

/// Supplies fresh masking evidence for the ledger marks captured with a verified head.
#[async_trait::async_trait]
pub trait ExactMasking: Send + Sync {
    async fn ledgers_unchanged(&self) -> Result<bool>;
}

struct ExactMaskWitness {
    ledger: EraseLedger,
    mark: Arc<LedgerMark>,
}

#[async_trait::async_trait]
impl ExactMasking for ExactMaskWitness {
    async fn ledgers_unchanged(&self) -> Result<bool> {
        let ledger = &self.ledger;
        if let Some(marks) = &ledger.marks {
            return Ok(!marks.marked_past(&self.mark).await?);
        }
        let chain = self.mark.0.iter().map(|(db, _)| Uuid::from_bytes(*db)).collect::<Vec<_>>();
        Ok(!overtaken(ledger.store.as_ref(), &ledger.domain, None, &chain, &self.mark).await?)
    }
}

/// What one reading of the ledgers of a chain found: every erase that reaches the database, and the newest entry of each
/// ledger that says so. Only [`ErasureReader::refresh`] forms one. A chain without any erase was read too, and its reading
/// names each ledger and hides nothing.
#[derive(Clone, Debug)]
pub struct Reading {
    erasures: Arc<LineageErasures>,
    mark: Arc<LedgerMark>,
}

impl Reading {
    /// What `ledgers` hide of the database `own`, with the erases that its root owes.
    fn of(own: Uuid, ledgers: &CapturedLedgers, birth_masks: &LineageErasures) -> Self {
        let mut merged = LineageErasures::default();
        for (db, ledger) in ledgers {
            if *db == own {
                merged.extend(&ledger.masks);
                merged.read_own_through(ledger.newest());
            } else {
                merged.extend_inherited(&ledger.masks);
                merged.read_through(*db.as_bytes(), ledger.newest());
            }
        }
        merged.extend_inherited(birth_masks);
        let mark = LedgerMark(ledgers.iter().map(|(db, ledger)| (*db.as_bytes(), ledger.newest())).collect());
        Self { erasures: Arc::new(merged), mark: Arc::new(mark) }
    }

    pub fn erasures(&self) -> &Arc<LineageErasures> { &self.erasures }

    pub fn mark(&self) -> &LedgerMark { &self.mark }

    /// Retain the same immutable prefix as the masks, even across a refresh of the reader.
    pub fn shared_mark(&self) -> Arc<LedgerMark> { Arc::clone(&self.mark) }
}

type CapturedLedgers = BTreeMap<Uuid, Arc<CapturedLedger>>;

#[derive(Debug, Default)]
struct LedgerCache {
    ledgers: Arc<CapturedLedgers>,
    /// The turn of the refresh whose chain `ledgers` follows.
    turn: u64,
    /// The last turn that a refresh took.
    begun: u64,
    /// `None` until the ledgers were read under the present `birth_masks`.
    current: Option<Reading>,
    /// The opening root owns the ordered jobs. Refresh only merges this projection.
    birth_masks: LineageErasures,
    /// How far each ledger was settled when the first opening asked, and what its marker says of the roots of this database.
    /// It never changes afterwards.
    settled: BTreeMap<Uuid, Option<(Settled, Kept)>>,
    /// The root that the database was opened from last, and what the markers say of it. An answer about another one is none.
    opened: Option<Root>,
    past: BTreeMap<Uuid, RootPastErases>,
    /// The ledgers whose marker did not admit a root that was opened here. A head over that root can still be read when a later
    /// root is asked for, as the birth of a filtered fork does. So they are read whole for as long as the database is open.
    whole: BTreeSet<Uuid>,
    charge: Option<Arc<MemoryReservation>>,
}

impl LedgerCache {
    /// The turn of a refresh that starts now, and the ledgers that it need not read again.
    fn begin(&mut self, own: Uuid) -> (u64, Arc<CapturedLedgers>) {
        self.begun = self.begun.saturating_add(1);
        let mut captured = Arc::clone(&self.ledgers);
        for (db, held) in self.ledgers.iter() {
            if !self.serves(own, *db, held) { Arc::make_mut(&mut captured).remove(db); }
        }
        (self.begun, captured)
    }

    /// Takes what the markers of the `asked` ledgers say of `root`. No later root leaves out more than one before it.
    fn open(&mut self, root: Option<Root>, asked: impl IntoIterator<Item = Uuid>, mut past: BTreeMap<Uuid, RootPastErases>) {
        self.whole.extend(asked.into_iter().filter(|db| !past.contains_key(db)));
        past.retain(|db, _| !self.whole.contains(db));
        self.opened = root;
        self.past = past;
    }

    /// Through which entry the rows of the ledger of `db` stay in the bucket.
    fn left_through(&self, own: Uuid, db: Uuid) -> Option<u64> {
        opening::left_through(self.past.get(&db), own.as_bytes(), self.opened)
    }

    /// Whether `ledger`, read for `db`, left out no row that the root which is open now can hold.
    fn serves(&self, own: Uuid, db: Uuid, ledger: &CapturedLedger) -> bool {
        opening::still_serves(ledger.left, self.left_through(own, db))
    }

    fn merge_held(&self, own: Uuid, judged: &mut CapturedLedgers) {
        for (db, ledger) in judged {
            if let Some(held) = self.ledgers.get(db)
                && !Arc::ptr_eq(ledger, held) && self.serves(own, *db, held) && !ledger.is_later(held)
            {
                *ledger = Arc::clone(held);
            }
        }
    }

    fn shared_reading(&mut self, own: Uuid, next: CapturedLedgers) -> &Reading {
        if !same_ledgers(&next, &self.ledgers) {
            self.ledgers = Arc::new(next);
            self.current = None;
        }
        self.current.get_or_insert_with(|| Reading::of(own, &self.ledgers, &self.birth_masks))
    }

    /// A later refresh already chose the chain. Advance just the ledgers that chain names.
    fn follow(&self, judged: &CapturedLedgers) -> CapturedLedgers {
        self.ledgers.iter().map(|(db, held)| (*db, pick_ledger(judged.get(db), held))).collect()
    }

    /// The erases of the ledgers that the refresh of `turn` judged, one for each database of its chain. The shared reading
    /// follows the chain of the newest turn, and none of its ledgers falls back.
    fn settle(&mut self, own: Uuid, turn: u64, mut judged: CapturedLedgers) -> Arc<LineageErasures> {
        self.merge_held(own, &mut judged);
        // A refresh that began under an earlier root can lack rows that the present one needs. Its reader asks again.
        if judged.iter().any(|(db, ledger)| !self.serves(own, *db, ledger)) { return Reading::of(own, &judged, &self.birth_masks).erasures; }
        if turn > self.turn {
            self.turn = turn;
            return Arc::clone(&self.shared_reading(own, judged).erasures);
        }
        let next = self.follow(&judged);
        let same = same_ledgers(&judged, &next);
        let shared = self.shared_reading(own, next);
        if same {
            Arc::clone(&shared.erasures)
        } else {
            Reading::of(own, &judged, &self.birth_masks).erasures
        }
    }

    /// Gives back the memory of the answers that the open runs kept long enough.
    fn give_back_runs(&self) {
        for runs in self.ledgers.values().filter_map(|ledger| ledger.runs.as_ref()) { runs.give_back(); }
    }

    /// What `memory` charges for this cache, `None` where the node has no room for a charge.
    fn reservation(&mut self, memory: &Arc<MemoryBudget>) -> Option<&mut MemoryReservation> {
        if self.charge.is_none() { self.charge = memory.try_reserve(0); }
        self.charge.as_mut().and_then(Arc::get_mut)
    }

    fn subjects(&self) -> usize { self.ledgers.values().map(|ledger| ledger.masks.subjects()).sum() }

    fn bytes(&self) -> usize {
        let runs = self.ledgers.values().filter_map(|ledger| ledger.runs.as_ref()).map(|runs| runs.bytes());
        runs.fold(self.subjects().saturating_mul(SUBJECT_BYTES as usize), usize::saturating_add)
    }
}

#[derive(Clone, Debug)]
struct CapturedLedger {
    positions: Vec<u64>,
    retired: Option<u64>,
    masks: LineageErasures,
    /// The last entry whose rows this reading could leave in the bucket.
    left: Option<u64>,
    /// The count of the retired entries, from the reading that made `masks`. It holds for as long as `retired` does.
    relied: Option<Relied>,
    /// The open runs that hold the units of the retired entries. `masks` asks the same ones.
    runs: Option<Arc<OpenRuns>>,
}

/// Whether both name the same databases and hold the same ledger of each.
fn same_ledgers(one: &CapturedLedgers, other: &CapturedLedgers) -> bool {
    one.len() == other.len() && one.iter().zip(other).all(|((a, one), (b, other))| a == b && Arc::ptr_eq(one, other))
}

fn pick_ledger(incoming: Option<&Arc<CapturedLedger>>, held: &Arc<CapturedLedger>) -> Arc<CapturedLedger> {
    match incoming {
        Some(ledger) => Arc::clone(ledger),
        None => Arc::clone(held),
    }
}

impl CapturedLedger {
    fn is_later(&self, held: &Self) -> bool { is_later(self.newest(), self.retired, held.newest(), held.retired) || self.answers_more(held) }

    /// Whether this is the same reading as `held`, and only this one opened the runs.
    fn answers_more(&self, held: &Self) -> bool {
        (self.newest(), self.retired) == (held.newest(), held.retired) && self.runs.is_some() && held.runs.is_none()
    }

    /// Whether a unit of a retired entry has to be asked of runs that are not open.
    fn lacks_runs(&self) -> bool { limits::ledger_lacks_runs(self.retired.is_some(), self.runs.is_some()) }

    fn newest(&self) -> Option<u64> { self.positions.last().copied().max(self.retired) }
}

/// Passive: one database's reader over its lineage chain's erase ledgers (Pass D §4, N22).
/// Caches each ledger by its newest entry for incremental refreshes, charged to the node's memory,
/// and re-reads ancestors' masking afresh past a captured [`LedgerMark`] when a read needs remasking.
pub struct ErasureReader {
    store: Arc<UnitStore>,
    domain: String,
    own: Uuid,
    marks: Option<MaskingMarks>,
    memory: Option<Arc<MemoryBudget>>,
    cache: std::sync::Mutex<LedgerCache>,
}

impl ErasureReader {
    pub fn new(store: Arc<UnitStore>, domain: String, own: Uuid, marks: Option<MaskingMarks>) -> Self {
        Self { store, domain, own, marks, memory: None, cache: std::sync::Mutex::new(LedgerCache::default()) }
    }

    /// The database that reads under the ledgers.
    pub fn database(&self) -> Uuid { self.own }

    /// Charges `memory` for the ledgers this reader keeps.
    pub fn charged_to(self, memory: Arc<MemoryBudget>) -> Self { Self { memory: Some(memory), ..self } }

    /// Whether the node's memory pays for every ledger this reader keeps.
    pub fn is_charged(&self) -> bool {
        let cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        self.memory.is_none() || cache.charge.as_ref().map_or(0, |charge| charge.bytes()) == cache.bytes()
    }

    /// Charges the node for what the cache holds now. No read can go without a mask, so a node that has no room keeps the
    /// ledgers all the same: the charge stays at what fitted, and the next refresh asks again.
    fn charge(&self, cache: &mut LedgerCache) {
        cache.give_back_runs();
        let Some(memory) = &self.memory else { return };
        let bytes = cache.bytes();
        let Some(charge) = cache.reservation(memory) else { return };
        charge.settle_to(bytes).ok();
    }

    /// Fold the selected root before publishing any change. An equal projection preserves
    /// the merged capture. The cache holds no independent sequence of jobs.
    /// Only the root can answer which original closures a boundary must carry forward.
    pub fn owe_from_birth(&self, owed: &[AppliedClosure]) -> Result<()> {
        let masks = birth_masks(owed)?;
        let mut cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if cache.birth_masks != masks {
            cache.birth_masks = masks;
            cache.current = None;
        }
        Ok(())
    }

    fn unread_settled_ledgers(&self, chain: &[Uuid]) -> Vec<Uuid> {
        let cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        chain.iter().copied().filter(|db| !cache.ledgers.contains_key(db) && !cache.settled.contains_key(db)).collect()
    }

    fn record_settled(&self, read: BTreeMap<Uuid, Option<(Settled, Kept)>>) -> BTreeMap<Uuid, Option<(Settled, Kept)>> {
        let mut cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for (db, kept) in read {
            if !cache.ledgers.contains_key(&db) { cache.settled.entry(db).or_insert(kept); }
        }
        cache.settled.clone()
    }

    /// Leaves the rows of the settled erases of each ledger of `chain` in the bucket, for as long as the database is open from
    /// `root`, one of its own. `published` says whether the register names that root as published. It is asked only after the
    /// marker of every ledger was read, and only where one stands ([`crate::settled::opening`]). A ledger that was read before
    /// stays as it is, and each marker is read once.
    ///
    /// Whoever opens another root asks again. A ledger whose marker does not admit that root is then read whole by the next
    /// [`Self::refresh`], and so is each one where `root` is `None`. It stays whole under every later root.
    ///
    /// Nothing here can keep a database closed. Where a marker or the register is not known, every row is read.
    pub async fn leave_settled(&self, chain: &[Uuid], root: Option<Root>, published: impl Future<Output = Result<bool>>) {
        let Some(root) = root else {
            self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner).open(None, chain.iter().copied(), BTreeMap::new());
            return;
        };
        let settled = self.record_settled(self.read_settled(self.unread_settled_ledgers(chain)).await);
        let published = self.root_published(&settled, published).await;
        let past = self.past_for_root(root, &settled, published);
        let mut cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        // A ledger whose marker could not be read is read whole, and stays so under a later root.
        cache.open(Some(root), chain.iter().copied().chain(settled.into_keys()), past);
    }

    /// What the marker of each `unread` ledger says. One that could not be read is left out.
    async fn read_settled(&self, unread: Vec<Uuid>) -> BTreeMap<Uuid, Option<(Settled, Kept)>> {
        let mut read = BTreeMap::new();
        for db in unread {
            match self.kept_through(db).await {
                Ok(kept) => { read.insert(db, kept); }
                Err(error) => tracing::warn!(database = %self.own, ledger = %db, code = error.code.name, "How far an erase ledger is settled is not known. All of its rows are read"),
            }
        }
        read
    }

    /// Whether the register names the opened root as `published`, asked only where a marker stands.
    async fn root_published(
        &self, settled: &BTreeMap<Uuid, Option<(Settled, Kept)>>, published: impl Future<Output = Result<bool>>,
    ) -> bool {
        settled.values().any(Option::is_some) && match published.await {
            Ok(published) => published,
            Err(error) => {
                tracing::warn!(database = %self.own, code = error.code.name, "Whether the opened root is published is not known. The rows of settled erases are read unless a marker names the root");
                false
            }
        }
    }

    fn past_for_root(
        &self, root: Root, settled: &BTreeMap<Uuid, Option<(Settled, Kept)>>, published: bool,
    ) -> BTreeMap<Uuid, RootPastErases> {
        settled.iter().filter_map(|(db, kept)| {
            let (settled, kept) = kept.as_ref()?;
            Some((*db, RootPastErases::of(*self.own.as_bytes(), root, settled.through, kept, published)?))
        }).collect()
    }

    /// Through which entry the ledger of `issuer` is settled, and what its marker says of the roots of this database.
    async fn kept_through(&self, issuer: Uuid) -> Result<Option<(Settled, Kept)>> {
        let Some(marked) = crate::settled::newest(self.store.as_ref(), &self.domain, issuer).await? else { return Ok(None) };
        Ok(Some((marked.settled, marked.kept_of(self.store.as_ref(), self.own).await?)))
    }

    /// How many entries of the ledger of `db` the opening found settled. Its mark counts each of them.
    fn settled_entries(&self, db: Uuid) -> u64 {
        let cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.settled.get(&db).and_then(Option::as_ref).map_or(0, |(settled, _)| settled.entries)
    }

    /// `ledger` with the runs that hold the units of its retired entries. `known` is the reading before it, whose filters are kept.
    /// Where the runs do not open, the masks say so for each unit that they do not name, and everything else goes on. The next
    /// refresh tries again.
    async fn with_runs(&self, db: Uuid, mut ledger: Arc<CapturedLedger>, known: Option<&Arc<CapturedLedger>>) -> Arc<CapturedLedger> {
        let (Some(marks), Some(relied)) = (&self.marks, ledger.relied.filter(|_| ledger.lacks_runs())) else { return ledger };
        let known = known.and_then(|known| known.runs.as_deref());
        match OpenRuns::open(self.store.as_ref(), &self.domain, db, relied, known, Arc::clone(&marks.clock), self.memory.as_ref()).await {
            Ok(runs) => {
                let runs = Arc::new(runs);
                let opened = Arc::make_mut(&mut ledger);
                opened.masks.open_runs(*db.as_bytes(), Arc::clone(&runs) as Arc<dyn RunsOfUnits>);
                opened.runs = Some(runs);
                ledger
            }
            Err(error) => {
                tracing::warn!(database = %self.own, ledger = %db, code = error.code.name, "The closed units of the retired erases are not known. A write that names a unit is refused until they are");
                ledger
            }
        }
    }

    /// Move only the ledgers that need runs out of this refresh's private map.
    /// A newly read ledger is unique, while a retry must leave every earlier capture unchanged.
    async fn install_runs(&self, judged: &mut CapturedLedgers, captured: &CapturedLedgers) {
        let missing: Vec<_> = judged.extract_if(.., |_, ledger| ledger.lacks_runs()).collect();
        for (db, ledger) in missing {
            let opened = self.with_runs(db, ledger, captured.get(&db)).await;
            judged.insert(db, opened);
        }
    }

    /// Through which entry the rows of the ledger of `db` stay in the bucket.
    fn left_through(&self, db: Uuid) -> Option<u64> {
        self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner).left_through(self.own, db)
    }

    fn snapshot_confirmed(&self, chain: &[Uuid]) -> Option<(Reading, Arc<CapturedLedgers>)> {
        let cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let reading = cache.current.as_ref()?;
        let serves = |db: &Uuid| cache.ledgers.get(db).is_some_and(|held| cache.serves(self.own, *db, held));
        // A full refresh tries again to open runs that did not open.
        if !limits::cache_matches_chain(
            chain.len(), cache.ledgers.len(), chain.iter().all(serves), cache.ledgers.values().any(|held| held.lacks_runs()),
        ) {
            return None;
        }
        Some((reading.clone(), Arc::clone(&cache.ledgers)))
    }

    async fn marks_current(&self, chain: &[Uuid], mark: &LedgerMark) -> Result<bool> {
        if let Some(marks) = &self.marks {
            Ok(!marks.marked_past(mark).await?)
        } else {
            Ok(!overtaken(self.store.as_ref(), &self.domain, None, chain, mark).await?)
        }
    }

    /// Whether no ledger retired an entry since it was captured.
    async fn frontiers_stand(&self, ledgers: &CapturedLedgers) -> Result<bool> {
        for (db, ledger) in ledgers {
            let retired = retirement::frontier(self.store.as_ref(), &self.domain, *db).await?.map(|record| record.through);
            if retired != ledger.retired { return Ok(false); }
        }
        Ok(true)
    }

    /// Whether the newest reading still shares the masks of `reading`.
    fn still_reads(&self, reading: &Reading) -> bool {
        let cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.current.as_ref().is_some_and(|now| Arc::ptr_eq(&reading.erasures, &now.erasures))
    }

    /// Confirm the exact cached mask without advancing the writer's reader or borrowing it across I/O.
    /// A changed chain, retirement frontier or issuer mark requires a full ordered refresh.
    pub async fn confirmed_masks(&self, chain: &[Uuid]) -> Result<Option<Reading>> {
        let Some((reading, ledgers)) = self.snapshot_confirmed(chain) else { return Ok(None) };
        if !self.marks_current(chain, &reading.mark).await? { return Ok(None); }
        if !self.frontiers_stand(&ledgers).await? { return Ok(None); }
        if !self.still_reads(&reading) { return Ok(None); }
        Ok(Some(reading))
    }

    /// The subjects that the ledgers of the chain hold as last read, counted as [`Self::refresh`] counts them.
    pub fn held_subjects(&self) -> usize {
        self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner).subjects()
    }

    /// The newest reading: the masks and the exact ledger prefix that they cover. `None` says that the ledgers were not read,
    /// or not since the root that the database opened from named other erases it owes.
    pub fn reading(&self) -> Option<Reading> {
        self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner).current.clone()
    }

    /// The retirement frontier of `db` observed by the most recent refresh, if `db` is in the cached chain.
    pub fn retired_through(&self, db: Uuid) -> Option<Option<u64>> {
        self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .ledgers.get(&db).map(|ledger| ledger.retired)
    }

    /// [`Self::reading`] for whoever answers over rows. Without a reading nobody knows which rows are erased, so it refuses.
    pub fn require_reading(&self) -> Result<Reading> {
        self.reading().ok_or_else(|| Anomaly::from_code(
            crate::errors::ERASES_UNREAD, "The erase ledgers of the database were not read, so no row of it can be answered",
        ))
    }

    /// The entries of a newly reflected ancestor suffix in the captured committed prefix.
    /// The upper bound must name an entry in that prefix, even if a later refresh has advanced the capture.
    #[allow(clippy::indexing_slicing, reason = "Each bound is a cut that a search of the same slice returned.")]
    pub fn inherited_positions(&self, issuer: Uuid, after: Option<u64>, through: u64) -> Result<Vec<u64>> {
        let cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let ledger = cache.ledgers.get(&issuer).filter(|_| issuer != self.own)
            .ok_or_else(|| corrupt("The inherited erase suffix names an uncaptured ancestor ledger"))?;
        if ledger.retired.is_some_and(|retired| Some(retired) > after) {
            return Err(retirement::erase_retired());
        }
        let end = ledger.positions.binary_search(&through)
            .map_err(|_| corrupt("The inherited erase suffix ends outside the captured ledger prefix"))? + 1;
        let start = ledger.positions[..end].partition_point(|position| Some(*position) <= after);
        Ok(ledger.positions[start..end].to_vec())
    }

    /// Reads the exact subjects of the entries that [`Self::inherited_positions`] names.
    pub async fn inherited_subjects(
        &self, issuer: Uuid, after: Option<u64>, through: u64,
    ) -> Result<Vec<ErasedSubjects>> {
        let positions = self.inherited_positions(issuer, after, through)?;
        let mut suffix = Vec::with_capacity(positions.len());
        for position in positions {
            let (_, entry_subjects) = subjects(self.store.as_ref(), &self.domain, issuer, position).await?;
            suffix.push(entry_subjects);
        }
        Ok(suffix)
    }

    /// Opens the committed portions newly reflected by one member record.
    /// Every upper bound comes from that record and every lower bound from its applied predecessor.
    pub async fn open_inherited_masks(
        &self, ranges: &[([u8; 16], Option<u64>, u64)],
    ) -> Result<LineageErasures> {
        let mut masks = LineageErasures::default();
        let mut seen = BTreeSet::new();
        for &(issuer, after, through) in ranges {
            let database = Uuid::from_bytes(issuer);
            if !limits::inherited_range_valid(database == self.own, seen.insert(issuer), after, through) {
                return Err(corrupt("An inherited mask must advance each named foreign issuer once"));
            }
            for position in self.inherited_range(database, after, through).await? {
                let (entry, subjects) = subjects(&self.store, &self.domain, database, position).await?;
                let mut read = LineageErasures::default();
                entry.read_into(&mut read, database, position, &subjects)?;
                masks.extend_inherited(&read);
            }
            masks.read_through(issuer, Some(through));
        }
        Ok(masks)
    }

    /// The entries of `database` above `after` up to the one at `through`, which its mark has to cover.
    #[allow(clippy::indexing_slicing, reason = "Each bound is a cut that a search of the same slice returned.")]
    async fn inherited_range(&self, database: Uuid, after: Option<u64>, through: u64) -> Result<Vec<u64>> {
        let marks = self.marks.as_ref().ok_or_else(|| unconfigured(Db(database)))?;
        let mark = marks.fresh(database).await?;
        if mark.erase < Some(through) {
            return Err(corrupt("An inherited mask extends beyond the committed issuer prefix"));
        }
        let (retired, positions) = retained_positions(&self.store, &self.domain, database).await?;
        if retirement::through(retired) > after {
            return Err(retirement::erase_retired());
        }
        let prefix = committed_prefix(positions, database, mark, retired)?;
        let end = prefix.binary_search(&through)
            .map_err(|_| corrupt("An inherited mask ends at no entry of the committed issuer prefix"))? + 1;
        let start = prefix[..end].partition_point(|position| Some(*position) <= after);
        Ok(prefix[start..end].to_vec())
    }

    /// Refreshes the ledgers of `chain`, the database and every database whose erase reaches it.
    /// Reads only the suffix of a cached ledger while its retirement frontier is unchanged.
    /// With masking marks configured, a ledger is listed only once its database's masking mark is past what was last
    /// read of it: `own`'s mark read afresh, each other database's as `ancestors` says.
    /// A ledger whose mark was lost refuses `rtdb.erasure/masking-mark-missing`, also where the mark was opened again at no
    /// position, and one that lacks any entry at or below its mark refuses `rtdb.multi/erase-ledger`: the listing has to hold as
    /// many as the mark counts, less the retired ones. An entry past a mark is one its writer has not acknowledged, the first
    /// one included, and stays out.
    ///
    /// It answers from the ledgers that it judged itself, each as this refresh or a later one read it. Refreshes of one reader
    /// may overlap: what they share only saves reads. This refresh takes its turn before it awaits `chain`, so the refresh
    /// with the newest turn read its chain and its marks after every earlier one began. Its chain decides which ledgers
    /// [`Self::reading`] names.
    pub async fn refresh(
        &self, chain: impl Future<Output = Result<Vec<Uuid>>>, ancestors: AncestorMarks,
    ) -> Result<Arc<LineageErasures>> {
        let (turn, captured) = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner).begin(self.own);
        let chain = chain.await?;
        let masked = self.read_chain_marks(&chain, ancestors).await?;
        let mut judged = self.refresh_chain(&chain, &masked, &captured).await?;
        self.install_runs(&mut judged, &captured).await;
        // Nothing changes until every ledger is read, so that a reading never names an entry whose erases
        // it does not hold.
        let mut cache = self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let erasures = cache.settle(self.own, turn, judged);
        self.charge(&mut cache);
        Ok(erasures)
    }

    /// The mark of each database of `chain`, or none where no masking marks are configured.
    async fn read_chain_marks(&self, chain: &[Uuid], ancestors: AncestorMarks) -> Result<BTreeMap<Uuid, MaskingMark>> {
        let mut masked = BTreeMap::new();
        if let Some(marks) = &self.marks {
            for db in chain { masked.insert(*db, self.chain_mark(marks, db, ancestors).await?); }
        }
        Ok(masked)
    }

    async fn chain_mark(&self, marks: &MaskingMarks, db: &Uuid, ancestors: AncestorMarks) -> Result<MaskingMark> {
        Ok(match mark_age::source(*db == self.own, ancestors) {
            MarkSource::Own => marks.read(*db).await?,
            MarkSource::Held => marks.leased(*db).await?,
            MarkSource::Register => marks.fresh(*db).await?,
        })
    }

    async fn refresh_chain(
        &self, chain: &[Uuid], masked: &BTreeMap<Uuid, MaskingMark>, captured: &CapturedLedgers,
    ) -> Result<CapturedLedgers> {
        let mut judged = BTreeMap::new();
        for db in chain {
            judged.insert(*db, self.refresh_ledger(db, masked.get(db).copied(), captured.get(db)).await?);
        }
        Ok(judged)
    }

    /// The ledger of `db` under its `mark`: the one that was `captured` where that is held, else with the suffix behind it.
    async fn refresh_ledger(
        &self, db: &Uuid, mark: Option<MaskingMark>, captured: Option<&Arc<CapturedLedger>>,
    ) -> Result<Arc<CapturedLedger>> {
        let (store, domain) = (self.store.as_ref(), self.domain.as_str());
        let before = retirement::frontier(store, domain, *db).await?;
        let retired = before.map(|record| record.through);
        let cached = captured.filter(|ledger| ledger.retired == retired);
        let mark = self.resolve_refresh_mark(db, mark, before, cached).await?;
        if let (Some(mark), Some(ledger)) = (mark, cached)
            && is_held(ledger.newest(), mark.erase, retired)
        {
            return Ok(Arc::clone(ledger));
        }
        let advance = self.advance_ledger(db, mark, before, retired, cached).await;
        require_frontier(store, domain, *db, before).await?;
        advance
    }

    async fn resolve_refresh_mark(
        &self, db: &Uuid, mark: Option<MaskingMark>, before: Option<retirement::Retirement>,
        cached: Option<&Arc<CapturedLedger>>,
    ) -> Result<Option<MaskingMark>> {
        let (Some(marks), Some(mut read)) = (&self.marks, mark) else { return Ok(mark) };
        if limits::should_check_whole(before.is_some(), cached.is_some_and(|ledger| ledger.newest().is_some())) {
            read = marks.whole_over_a_told_erase(*db, read).await?;
        }
        let settled = self.settled_entries(*db);
        if read.over(before).entries < settled { read = marks.counting(*db, before, settled).await?; }
        Ok(Some(read))
    }

    async fn advance_ledger(
        &self, db: &Uuid, mark: Option<MaskingMark>, before: Option<retirement::Retirement>,
        retired: Option<u64>, cached: Option<&Arc<CapturedLedger>>,
    ) -> Result<Arc<CapturedLedger>> {
        let (store, domain) = (self.store.as_ref(), self.domain.as_str());
        let positions = positions_above(store, domain, *db, retired).await?;
        let (positions, relied) = match (&self.marks, mark) {
            (Some(marks), Some(read)) => marks.committed(store, *db, read, before, positions).await?,
            _ => unmarked(*db, before, positions)?,
        };
        let newest = positions.last().copied().max(retired);
        if let Some(ledger) = cached && newest <= ledger.newest() {
            return Ok(Arc::clone(ledger));
        }
        let (mut ledger, start) = self.ledger_before(*db, retired, relied, cached, positions).await?;
        self.apply_suffix_entries(db, &mut ledger, start).await?;
        Ok(Arc::new(ledger))
    }

    /// Reuse the validated listing for the next private capture and return the first entry still to read.
    /// The prefix belongs to the cached masks, even if a later listing differs below their endpoint.
    async fn ledger_before(
        &self, db: Uuid, retired: Option<u64>, relied: Option<Relied>, cached: Option<&Arc<CapturedLedger>>,
        mut positions: Vec<u64>,
    ) -> Result<(CapturedLedger, usize)> {
        // A mostly retired listing need not keep its original capacity for the lifetime of the reader.
        if positions.capacity() > positions.len().saturating_mul(2) { positions.shrink_to_fit(); }
        let Some(ledger) = cached else {
            let mut empty = self.empty_captured_ledger(db, retired, relied).await?;
            empty.positions = positions;
            return Ok((empty, 0));
        };
        let start = positions.partition_point(|position| Some(*position) <= ledger.newest());
        if positions.get(..start) != Some(ledger.positions.as_slice()) {
            drop(positions.splice(..start, ledger.positions.iter().copied()));
        }
        let next = CapturedLedger {
            positions, retired: ledger.retired, masks: ledger.masks.clone(), left: ledger.left,
            relied: ledger.relied, runs: ledger.runs.clone(),
        };
        Ok((next, ledger.positions.len()))
    }

    async fn empty_captured_ledger(
        &self, db: Uuid, retired: Option<u64>, relied: Option<Relied>,
    ) -> Result<CapturedLedger> {
        let mut masks = LineageErasures::default();
        if let Some(through) = retired {
            masks.retire_through(*db.as_bytes(), through);
        }
        Ok(CapturedLedger { positions: Vec::new(), retired, masks, left: None, relied, runs: None })
    }

    async fn apply_suffix_entries(&self, db: &Uuid, ledger: &mut CapturedLedger, start: usize) -> Result<()> {
        let (store, domain) = (self.store.as_ref(), self.domain.as_str());
        let suffix = ledger.positions.iter().skip(start);
        let left = self.left_through(*db);
        ledger.left = opening::combined_bound(ledger.left, left);
        for &position in suffix {
            if opening::leaves_rows(left, position) {
                let held = BTreeSet::from([rtdb_index::generation::router_models_table()]);
                let (entry, held) = open_subjects_of(store, domain, *db, position, Some(&held)).await?;
                entry.read_leaving_rows(&mut ledger.masks, *db, position, &held)?;
                continue;
            }
            let (entry, subjects) = open_subjects(store, domain, *db, position).await?;
            entry.read_into(&mut ledger.masks, *db, position, &subjects)?;
        }
        Ok(())
    }

    /// The rows of `tables`, or of every table, that the entry of `issuer` at `position` names, for masks that left them in the
    /// ledger ([`LineageErasures::leave_out`]). An entry or a page that does not open refuses
    /// `rtdb.erasure/erases-not-known`, whatever the cause, so that nobody takes it for "no erase names the row".
    pub async fn left_out_rows(
        &self, issuer: [u8; 16], position: u64, tables: Option<&BTreeSet<TableRef>>,
    ) -> Result<([u8; 16], ErasedSubjects)> {
        let (store, domain, database) = (self.store.as_ref(), self.domain.as_str(), Uuid::from_bytes(issuer));
        let read = open_subjects_of(store, domain, database, position, tables).await;
        // A retired entry is gone for good. That has an answer of its own.
        match retirement::require_entry(store, domain, database, position).await {
            Err(retired) if retired.code == crate::errors::ERASE_RETIRED => return Err(retired),
            Err(error) => return Err(rtdb_domain::errors::erases_not_known(error)),
            Ok(()) => {}
        }
        read.map(|(_, subjects)| (issuer, subjects)).map_err(rtdb_domain::errors::erases_not_known)
    }

    /// Re-reads each ancestor's masking mark once afresh past `ledgers` and returns updated lineage erasures if any
    /// ancestor moved. Returns `Ok(None)` when no masking marks are configured or no ancestor moved.
    pub async fn remasked(
        &self, ledgers: &LedgerMark, current: &LineageErasures,
    ) -> Result<Option<Arc<LineageErasures>>> {
        let Some(marks) = &self.marks else { return Ok(None); };
        let mut delta = LineageErasures::default();
        let mut moved = false;
        for (db, newest) in &ledgers.0 {
            let db = Uuid::from_bytes(*db);
            if db == self.own { continue; }
            moved |= self.remask_ancestor(marks, db, *newest, &mut delta).await?;
        }
        Ok(moved.then(|| with_inherited(current, &delta)))
    }

    async fn remask_ancestor(
        &self, marks: &MaskingMarks, db: Uuid, newest: Option<u64>, delta: &mut LineageErasures,
    ) -> Result<bool> {
        let Some(suffix) = self.ancestor_suffix(marks, db, newest).await? else { return Ok(false) };
        for position in suffix {
            let (entry, subjects) = subjects(self.store.as_ref(), &marks.domain, db, position).await?;
            entry.read_into(delta, db, position, &subjects)?;
        }
        Ok(true)
    }

    /// The committed entries of the ancestor `db` past `newest`, `None` where its mark did not pass it.
    async fn ancestor_suffix(&self, marks: &MaskingMarks, db: Uuid, newest: Option<u64>) -> Result<Option<Vec<u64>>> {
        let (store, domain) = (self.store.as_ref(), marks.domain.as_str());
        let mut mark = marks.fresh(db).await?;
        if newest.is_some() { mark = marks.whole_over_a_told_erase(db, mark).await?; }
        let (retired, positions) = retained_positions(store, domain, db).await?;
        if limits::past_capture(retirement::through(retired), newest) { return Err(retirement::erase_retired()); }
        let (mark, positions) = marks.whole(store, db, mark, retired, positions).await?;
        if !limits::past_capture(mark.erase, newest) { return Ok(None); }
        let prefix = committed_prefix(positions, db, mark, retired)?;
        Ok(Some(prefix.into_iter().filter(|position| limits::past_capture(Some(*position), newest)).collect()))
    }
}

/// `current` with what the ancestors say in `delta`.
fn with_inherited(current: &LineageErasures, delta: &LineageErasures) -> Arc<LineageErasures> {
    let mut remasked = current.clone();
    remasked.extend_inherited(delta);
    Arc::new(remasked)
}

/// Whether an erase of the chain closed one of `units`, for whoever takes a new version. This never waits. Where only a page of
/// the runs knows, the page is fetched beside the caller and the answer is [`unit_not_known`]. The repeat finds what was read.
/// All of `units` are asked at once, so that many of them need no more repeats than one.
///
/// A write that is ordered again by itself brings `own`, and nothing is fetched for it: what it lacks is noted there, and it reads
/// that between its turns.
pub fn closes_one(
    masks: &LineageErasures, own: Option<&OwnAnswers>, units: impl IntoIterator<Item = [u8; 32]>,
) -> Result<bool> {
    let mut found = Some(false);
    for unit in units {
        found = crate::closed_units::own::include_answer(found.is_none(), unit_answer(masks, own, &unit));
        if found == Some(true) { break; }
    }
    found.ok_or_else(unit_not_known)
}

/// Whether `unit` is closed, `None` where only a page of the runs knows.
fn unit_answer(masks: &LineageErasures, own: Option<&OwnAnswers>, unit: &[u8; 32]) -> Option<bool> {
    match masks.closes(unit) {
        Closes::Closed => Some(true),
        Closes::Open => Some(false),
        Closes::Ask => ask_runs(masks, own, unit),
    }
}

fn ask_runs(masks: &LineageErasures, own: Option<&OwnAnswers>, unit: &[u8; 32]) -> Option<bool> {
    let mut found = Some(false);
    for runs in masks.runs_to_ask(unit)? {
        let answer = own.map_or_else(|| runs.ask(unit), |own| own.ask(&runs, unit));
        found = crate::closed_units::own::include_answer(found.is_none(), answer);
        if found == Some(true) { break; }
    }
    found
}

/// The refusal of a write whose unit has to be looked for. It is the same for a closed unit and for one that a filter admitted by
/// mistake, and it names neither the unit nor the reason.
pub fn unit_not_known() -> Anomaly {
    Anomaly::from_code(rtdb_domain::errors::ERASES_NOT_KNOWN, "What the older erases closed is not known now. Nothing was written. Try again")
}

/// The database's own ledger counts whole, including a prepared suffix.
/// Remember its endpoint before validating the marked prefix in place for both kinds of ledger.
async fn marked_newest(
    store: &UnitStore, marks: &MaskingMarks, db: Uuid, read: MaskingMark, is_own: bool,
    retired: Option<retirement::Retirement>, positions: Vec<u64>,
) -> Result<Option<u64>> {
    let (read, listed) = marks.whole(store, db, read, retired, positions).await?;
    let newest = listed.last().copied();
    let marked = committed_prefix(listed, db, read, retired)?;
    Ok(if is_own { newest } else { marked.last().copied() })
}

/// The newest erase of the ledger of `db` that counts now, as [`mark`] takes it.
async fn counted_newest(
    store: &UnitStore, domain: &str, marks: Option<&MaskingMarks>, db: Uuid, is_own: bool,
) -> Result<Option<u64>> {
    // The mark is read before the listing, so the listing holds every entry the mark covers.
    let masked = match marks {
        Some(marks) => Some((marks, marks.fresh(db).await?)),
        None => None,
    };
    let (retired, positions) = retained_positions(store, domain, db).await?;
    let newest = match masked {
        Some((marks, read)) => marked_newest(store, marks, db, read, is_own, retired, positions).await?,
        None => unmarked(db, retired, positions)?.0.last().copied(),
    };
    Ok(newest.max(retirement::through(retired)))
}

/// The newest erase of each ledger of `chain` that counts now, for a rewrite as for a read ([`ErasureReader::refresh`]).
/// `chain` starts with the database itself, whose own log holds its erases, so its ledger counts whole. Every other ledger
/// counts through its database's masking mark in `marks`: an entry past it was never acknowledged, no read applies it, and
/// after a declared loss nobody finishes it. Without `marks` only a chain that never erased is read.
/// Every ledger has to hold each entry that its mark covers, the database's own too. A ledger whose mark was lost refuses `rtdb.erasure/masking-mark-missing`, as every read does.
pub async fn mark(store: &UnitStore, domain: &str, marks: Option<&MaskingMarks>, chain: &[Uuid]) -> Result<LedgerMark> {
    let mut mark = Vec::with_capacity(chain.len());
    for (index, db) in chain.iter().enumerate() {
        mark.push((*db.as_bytes(), counted_newest(store, domain, marks, *db, index == 0).await?));
    }
    mark.sort_unstable();
    Ok(LedgerMark(mark))
}

/// Whether what a job applied, `planned`, is no longer what counts of the ledgers of `chain` ([`mark`]): some ledger counts
/// an erase the job did not apply, or the job applied an entry that does not count.
pub async fn overtaken(
    store: &UnitStore, domain: &str, marks: Option<&MaskingMarks>, chain: &[Uuid], planned: &LedgerMark,
) -> Result<bool> {
    for db in chain {
        let retired = retirement::frontier(store, domain, *db).await?.map(|record| record.through);
        if retired > planned.newest(*db.as_bytes()) {
            return Err(retirement::erase_retired());
        }
    }
    let current = mark(store, domain, marks, chain).await?;
    Ok(admit_publication(planned, &current) != PublicationAdmission::Admit)
}

fn record_chain_through(is_own: bool, db: Uuid, through: Option<u64>, erased: &mut LineageErasures) {
    if is_own { erased.read_own_through(through); } else { erased.read_through(*db.as_bytes(), through); }
}

fn extend_chain_entry(
    is_own: bool, db: Uuid, position: u64, entry: &Entry, subjects: &ErasedSubjects, erased: &mut LineageErasures,
) -> Result<()> {
    let mut read = LineageErasures::default();
    entry.read_into(&mut read, db, position, subjects)?;
    if is_own { erased.extend(&read); } else { erased.extend_inherited(&read); }
    Ok(())
}

async fn read_chain_entries(
    store: &UnitStore, domain: &str, db: Uuid, is_own: bool, through: Option<u64>,
    retired: Option<retirement::Retirement>, positions: Vec<u64>, erased: &mut LineageErasures,
) -> Result<Option<u64>> {
    let (mut number, mut newest) = (retirement::entries(retired), retirement::through(retired));
    for position in positions {
        if !limits::counts_through(position, through) { break; }
        let (entry, subjects) = subjects(store, domain, db, position).await?;
        number += 1;
        if entry.number != number { return Err(gap(db, position)); }
        newest = Some(position);
        extend_chain_entry(is_own, db, position, &entry, &subjects, erased)?;
    }
    Ok(newest)
}

async fn read_chain_ledger(
    store: &UnitStore, domain: &str, db: Uuid, is_own: bool, through: Option<u64>, erased: &mut LineageErasures,
) -> Result<()> {
    let (retired, positions) = retained_positions(store, domain, db).await?;
    if retirement::through(retired) > through { return Err(retirement::erase_retired()); }
    record_chain_through(is_own, db, through, erased);
    let newest = read_chain_entries(store, domain, db, is_own, through, retired, positions, erased).await?;
    if let Some(through) = through && !limits::suffix_reached_through(Some(through), newest) { return Err(gap(db, through)); }
    Ok(())
}

/// The erases of every ledger of `chain`, read whole: what a job built against them applies. Each entry is opened, so its
/// number shows that none before it is missing.
pub async fn chain_erasures(store: &UnitStore, domain: &str, chain: &[Uuid], mark: &LedgerMark) -> Result<LineageErasures> {
    let mut erased = LineageErasures::default();
    for (index, db) in chain.iter().enumerate() {
        read_chain_ledger(store, domain, *db, index == 0, mark.newest(*db.as_bytes()), &mut erased).await?;
    }
    Ok(erased)
}

fn gap(issuer: Uuid, position: u64) -> Anomaly {
    corrupt(format!("The erase ledger of {issuer} is missing an entry at or below {position}"))
}

#[cfg(test)]
mod tests {

    #[test]
    fn each_kind_of_discharge_is_evidence_of_its_own_kind() {
        use crate::purge::MemberDischarge;
        for (discharge, evidence, clears_what_a_descendant_staged) in [
            (MemberDischarge::CoveredThrough(9), finished::Evidence::Covered, false),
            (MemberDischarge::RewrittenAt(9), finished::Evidence::Claimed, true),
            (MemberDischarge::ClearAt(9), finished::Evidence::Claimed, true),
            (MemberDischarge::Disposed { at: 9, end: 4 }, finished::Evidence::Disposed, true),
        ] {
            assert_eq!(evidence_of(&discharge), evidence);
            let member = finished::Member { issuer: false, evidence: Some(evidence) };
            assert_eq!(finished::is_discharged(true, &[member]), clears_what_a_descendant_staged, "{discharge:?}");
        }
    }

    #[test]
    fn a_family_mask_digest_binds_each_scope_key_and_subject_coordinate() {
        let issuer = Uuid::from_bytes([1; 16]);
        let table = TableRef::new("app", "records");
        let iid = Iid([2; 16]);
        let mark = EraseMark { time: Timestamp(10), version: 3, ordinal: 1 };
        let mut subjects = ErasedSubjects {
            t_e: Timestamp(20), version: 4, tables: BTreeMap::new(),
            versions: [(table.clone(), [(iid, [mark].into())].into())].into(),
        };
        let (a, b, next) = ([8, 0], [9, 0], [9, 1]);
        let digest = |unit: [u8; 2]| rtdb_storage_encoding::key_id::KeyId::of(&unit).0;
        let bound = family_mask_digest(issuer, &[digest(a), digest(b)], &subjects);
        assert_eq!(bound, family_mask_digest(issuer, &[digest(b), digest(a)], &subjects));
        assert_ne!(bound, family_mask_digest(issuer, &[digest(a), digest(next)], &subjects));
        subjects.versions.get_mut(&table).unwrap().insert(iid, [EraseMark { ordinal: 2, ..mark }].into());
        assert_ne!(bound, family_mask_digest(issuer, &[digest(a), digest(b)], &subjects));
    }

    use super::*;

    #[test]
    fn the_erase_without_a_published_receipt_that_is_due_first_is_the_one_that_is_owed() {
        crate::run(async {
            use crate::purge_archive::tests::{entry, receipt};

            let store = rtdb_unit_store::memory::writer();
            let (issuer, registers) = (Uuid::from_u128(117), rtdb_store::register::RegisterStore::in_memory());
            let marks = MaskingMarks::new(registers.clone(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let register = MaskingMarkRegisters::new(&registers);
            register.open_masking_mark("test", Db(issuer)).await.unwrap();
            let mut after = None;
            for (number, position, erase_by) in [(1, 8, 200), (2, 9, 150), (3, 12, 120)] {
                let mut bytes = ENTRY.to_vec();
                ciborium::into_writer(&Entry { number, erase_by: Timestamp(erase_by), ..entry(issuer) }, &mut bytes).unwrap();
                put_unit(store.as_ref(), entry_key("test", issuer, position).unwrap(), Bytes::from(bytes)).await.unwrap();
                register.advance_masking_mark("test", Db(issuer), position, after, number).await.unwrap();
                after = Some(position);
            }
            let owed = async |through| marks.earliest_unsettled(store.as_ref(), issuer, Version(through)).await.unwrap();
            assert_eq!(owed(7).await, Unsettled::Nothing);
            assert_eq!(owed(8).await, Unsettled::Due(Timestamp(200)));
            assert_eq!(owed(9).await, Unsettled::Due(Timestamp(150)), "the later erase has an earlier deadline");

            let archive = marks.purge_archive(store.as_ref());
            archive.prepare(issuer, 8, &entry(issuer), receipt(issuer, 8), 0).await.unwrap();
            assert_eq!(owed(8).await, Unsettled::Due(Timestamp(200)), "a proposal settles nothing");
            archive.publish(issuer, 8, &entry(issuer)).await.unwrap().unwrap();
            assert_eq!(owed(8).await, Unsettled::Nothing);
            assert_eq!(owed(9).await, Unsettled::Due(Timestamp(150)));
            assert_eq!(owed(12).await, Unsettled::Due(Timestamp(120)));
            archive.prepare(issuer, 12, &entry(issuer), receipt(issuer, 12), 0).await.unwrap();
            archive.publish(issuer, 12, &entry(issuer)).await.unwrap().unwrap();
            assert_eq!(owed(12).await, Unsettled::Due(Timestamp(150)), "a settled erase does not hide an older one");
        })
    }

    #[test]
    fn an_erase_whose_entry_is_not_published_is_not_remembered_as_settled() {
        crate::run(async {
            use crate::purge_archive::tests::entry;

            let store = rtdb_unit_store::memory::writer();
            let (issuer, registers) = (Uuid::from_u128(118), rtdb_store::register::RegisterStore::in_memory());
            let marks = MaskingMarks::new(registers.clone(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let register = MaskingMarkRegisters::new(&registers);
            let owed = async || marks.earliest_unsettled(store.as_ref(), issuer, Version(8)).await.unwrap();
            assert_eq!(owed().await, Unsettled::NotEntered, "a ledger that reads as empty settles nothing");
            register.open_masking_mark("test", Db(issuer)).await.unwrap();
            let mut bytes = ENTRY.to_vec();
            ciborium::into_writer(&Entry { number: 1, erase_by: Timestamp(200), ..entry(issuer) }, &mut bytes).unwrap();
            put_unit(store.as_ref(), entry_key("test", issuer, 8).unwrap(), Bytes::from(bytes)).await.unwrap();
            assert_eq!(owed().await, Unsettled::NotEntered, "the mark has not reached the entry");
            register.advance_masking_mark("test", Db(issuer), 8, None, 1).await.unwrap();
            assert_eq!(owed().await, Unsettled::Due(Timestamp(200)));
        })
    }

    #[test]
    fn counting_ledger_pages_never_advances_the_row_iterator() {
        let seen = std::cell::Cell::new(0usize);
        let rows = (0..LEDGER_PAGE_SUBJECTS + 1).inspect(|_| seen.set(seen.get() + 1));
        let mut chunks = ledger_chunks(rows);
        assert_eq!((chunks.len(), seen.get()), (2, 0));
        assert_eq!(chunks.next().unwrap().len(), LEDGER_PAGE_SUBJECTS);
        assert_eq!((chunks.len(), seen.get()), (1, LEDGER_PAGE_SUBJECTS));
        assert_eq!(chunks.next(), Some(vec![LEDGER_PAGE_SUBJECTS]));
        assert_eq!(chunks.next(), None);
        assert_eq!(ledger_chunks(0..LEDGER_PAGE_SUBJECTS).len(), 1);
        assert_eq!(ledger_chunks(std::iter::empty::<Iid>()).len(), 0);
    }

    #[test]
    fn ledger_pages_preserve_the_tagged_bytes_and_numbering_of_each_family() {
        let (docs, notes) = (TableRef::new("public", "docs"), TableRef::new("public", "notes"));
        let iid = |n: usize| (n as u128).to_be_bytes();
        let mark = EraseMark { time: Timestamp(-7), version: 3, ordinal: 9 };
        let range = 0..=LEDGER_PAGE_SUBJECTS;
        let mut erased: Vec<_> = range.clone().rev().map(|n| (docs.clone(), Iid(iid(n)), n as u64)).collect();
        erased.push((notes.clone(), Iid(iid(0)), 1));
        let versions: Vec<_> = range.clone().rev().map(|n| (docs.clone(), Iid(iid(n)), mark)).collect();
        let places = range.map(|n| (docs.clone(), Iid(iid(n)))).collect();
        let formed = form_pages(Rows { erased: &erased, versions: &versions, places: &places }).unwrap();
        assert_eq!(formed.tables, [(docs, 6), (notes, 1)]);
        let mut expected = Vec::new();
        let mut add = |table: usize, page: u32, value: Page| {
            let mut bytes = PAGE.to_vec();
            ciborium::into_writer(&value, &mut bytes).unwrap();
            expected.push((table, page, Bytes::from(bytes)));
        };
        for (page, rows) in [(0, 0..LEDGER_PAGE_SUBJECTS), (1, LEDGER_PAGE_SUBJECTS..LEDGER_PAGE_SUBJECTS + 1)] {
            let subjects = rows.clone().map(|n| (iid(n), n as u64)).collect();
            let versions = rows.clone().map(|n| (iid(n), -7, 3, 9)).collect();
            add(0, page, Page { subjects, versions: vec![], places: vec![] });
            add(0, page + 2, Page { subjects: vec![], versions, places: vec![] });
            add(0, page + 4, Page { subjects: vec![], versions: vec![], places: rows.map(iid).collect() });
        }
        add(1, 0, Page { subjects: vec![(iid(0), 1)], versions: vec![], places: vec![] });
        expected.sort_unstable_by_key(|(table, number, _)| (*table, *number));
        assert_eq!(formed.pages, expected);
        let none = form_pages(Rows::NONE).unwrap();
        assert!(none.tables.is_empty() && none.pages.is_empty());
    }

    #[test]
    fn ledger_groups_borrow_the_first_table_name_and_hash_the_canonical_rows() {
        let (docs, notes) = (TableRef::new("public", "docs"), TableRef::new("public", "notes"));
        let (one, two) = (Iid([1; 16]), Iid([2; 16]));
        let earlier = EraseMark { time: Timestamp(10), version: 3, ordinal: 1 };
        let later = EraseMark { ordinal: 2, ..earlier };
        let erased = [(docs.clone(), one, 9), (docs.clone(), one, 3)];
        let versions = [(notes.clone(), two, later), (notes.clone(), two, earlier), (notes.clone(), two, later)];
        let places = BTreeSet::from([(docs.clone(), two), (notes.clone(), one)]);
        let grouped = rows_by_table(Rows { erased: &erased, versions: &versions, places: &places });
        assert!(std::ptr::eq(*grouped.first_key_value().unwrap().0, &erased[0].0));
        assert!(std::ptr::eq(*grouped.last_key_value().unwrap().0, &versions[0].0));
        let standing: BTreeMap<TableRef, TableRows> = [
            (docs.clone(), ([(one, 9)].into(), BTreeSet::new(), [two].into())),
            (notes.clone(), (BTreeMap::new(), [(two, earlier), (two, later)].into(), [one].into())),
        ].into();
        assert_eq!(table_digests(&grouped), table_digests(&standing));

        let (mut whole, mut exact) = (BTreeMap::new(), BTreeMap::new());
        gather_subjects(&docs, PageSubjects { whole: vec![(one, 9)], exact: vec![], places: vec![two] }, &mut whole, &mut exact);
        gather_subjects(&notes, PageSubjects {
            whole: vec![], exact: vec![(two, later), (two, earlier), (two, later)], places: vec![one],
        }, &mut whole, &mut exact);
        assert_eq!(whole, BTreeMap::from([(docs.clone(), BTreeMap::from([(one, 9)]))]));
        assert_eq!(exact, BTreeMap::from([(notes.clone(), BTreeMap::from([(two, BTreeSet::from([earlier, later]))]))]));
    }

    #[test]
    fn closed_units_and_resolutions_are_distinct_and_in_ledger_order() {
        assert_eq!(each_once(&[[8u8; 32], [1; 32], [8; 32], [2; 32]]), [[1; 32], [2; 32], [8; 32]]);
        let (a, b, c) = (([1u8; 16], 4u64), ([1; 16], 6), ([2; 16], 3));
        assert_eq!(each_once(&[c, b, a, b]), [a, b, c]);
        assert!(each_once::<[u8; 32]>(&[]).is_empty());
    }

    #[test]
    fn an_entry_records_each_subjects_erase_ordinal_and_one_whose_page_records_none_is_refused() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let (docs, issuer) = (TableRef::new("public", "docs"), Uuid::from_u128(1));
            let erased = [(docs.clone(), Iid([1; 16]), 3), (docs.clone(), Iid([2; 16]), 0), (docs.clone(), Iid([1; 16]), 5)];
            write(store.as_ref(), "test", issuer, 7, Timestamp(10), Timestamp(20), &erased, &[], &[], &[], &[issuer], EraseInflight::default())
                .await.unwrap();
            let (_, recorded) = subjects(store.as_ref(), "test", issuer, 7).await.unwrap();
            assert_eq!(recorded.of(&docs), Some(&BTreeMap::from([(Iid([1; 16]), 5), (Iid([2; 16]), 0)])),
                "a subject its transaction erased twice keeps the later erase's ordinal");

            #[derive(Serialize)]
            struct Unordered {
                iids: Vec<[u8; 16]>,
            }
            let mut page = PAGE.to_vec();
            ciborium::into_writer(&Unordered { iids: vec![[1; 16]] }, &mut page).unwrap();
            put_unit(store.as_ref(), page_key("test", issuer, 8, 0, 0, 0).unwrap(), Bytes::from(page)).await.unwrap();
            let entry = Entry {
                number: 1, erase_ordinals: BTreeSet::new(), tables: vec![(docs, 1)], t_e: Timestamp(30), erase_by: Timestamp(40), scope: vec![*issuer.as_bytes()], recovery_bucket: None,
                inflight_micros: 3_600_000_000, units: Vec::new(), resolves: Vec::new(), rows_owed: false, part_of: None,
                kept_totals: BTreeSet::new(),
                page_set: 0,
            };
            let mut bytes = ENTRY.to_vec();
            ciborium::into_writer(&entry, &mut bytes).unwrap();
            put_unit(store.as_ref(), entry_key("test", issuer, 8).unwrap(), Bytes::from(bytes)).await.unwrap();
            assert_eq!(subjects(store.as_ref(), "test", issuer, 8).await.unwrap_err().code.name, "rtdb.multi/erase-ledger",
                "a page written before its subjects carried their ordinals is refused");
        })
    }

    /// The provider leaf under a unit store opened at the storage root, planting and observing units past their
    /// sealing.
    struct Raw(Arc<rtdb_blob::memory::MemoryBlobStore>);

    impl Raw {
        fn at(key: &ObjectKey) -> ObjectKey { ObjectKey::new(rtdb_unit_contract::FamilySpace::Unit.prefix()).unwrap().join(key).unwrap() }

        async fn read(&self, key: &ObjectKey) -> Bytes {
            use rtdb_blob::BlobStore as _;
            self.0.read(&Self::at(key), None, &rtdb_blob::ReadContext::foreground()).await.unwrap()
        }

        async fn plant(&self, key: &ObjectKey, bytes: Bytes) {
            use rtdb_blob::BlobStore as _;
            assert!(matches!(self.0.create(&Self::at(key), bytes).await.unwrap(), rtdb_blob::CreateOutcome::Created(_)));
        }

        async fn remove(&self, key: &ObjectKey) {
            use rtdb_blob::BlobStore as _;
            let at = Self::at(key);
            let (_, tag) = self.0.get_tagged(&at, &rtdb_blob::ReadContext::foreground()).await.unwrap().expect("the unit is stored");
            assert!(self.0.delete_tagged(&at, &tag).await.unwrap().is_deleted());
        }
    }

    async fn sealed_store() -> (Raw, Arc<rtdb_unit_store::unit_store::UnitStore>) {
        let blob = rtdb_blob::memory::MemoryBlobStore::new("ns-erase-ledger");
        let (opened, _) = blob.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &rtdb_unit_contract::StorageRoot::root()).unwrap();
        let keyrings = rtdb_keys::memory::memory_keyrings(Arc::new(rtdb_keys::memory::ManualLeaseClock::default())).unwrap();
        let (units, _) = rtdb_unit_store::unit_store::UnitStore::open_provider(&std::env::temp_dir(), opened, keyrings, rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap();
        (Raw(blob), Arc::new(units))
    }

    async fn sealing_handle(
        units: &Arc<rtdb_unit_store::unit_store::UnitStore>,
        issuer: Uuid,
    ) -> (Arc<rtdb_keys::keyrings::PublicationKeys>, Arc<UnitStore>) {
        let lineage = rtdb_keys::names::LineageId(*issuer.as_bytes());
        let keys = Arc::new(rtdb_keys::keyrings::PublicationKeys::new(Arc::clone(units.keys()), lineage));
        let uploads = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(units) as Arc<UnitStore>, issuer, 0);
        let sealing = units.sealing(Arc::clone(&keys), uploads);
        (keys, sealing)
    }

    /// What a fresh reading of the ledger of `issuer` says of `unit`.
    async fn closes_now(reader: &ErasureReader, issuer: Uuid, unit: [u8; 32]) -> Result<bool> {
        Ok(reader.refresh(line(&[issuer]), AncestorMarks::Fresh).await?.closes_in_memory(&unit))
    }

    #[test]
    fn a_unit_marker_check_names_a_closed_unit_once_its_mark_is_raised() {
        crate::run(async {
            let (_raw, units) = sealed_store().await;
            let issuer = Uuid::from_u128(112);
            let (_, sealing) = sealing_handle(&units, issuer).await;
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let ledger = EraseLedger::new(Arc::clone(&units) as Arc<UnitStore>, units.as_ref().clone(), "test".into(), issuer, Some(marks.clone()));
            let reader = ErasureReader::new(Arc::clone(&units) as Arc<UnitStore>, "test".into(), issuer, Some(marks));
            ledger.write(sealing.as_ref(), OwedEntry {
                after: None, erase_ordinals: [2, 7].into(), position: 9, t_e: Timestamp(60), erase_by: Timestamp(95), erased: &[], versions: &[], places: &BTreeSet::new(), units: &[[9; 32]], resolves: &[], rows_owed: false, part_of: None,
                scope: vec![issuer], inflight: EraseInflight::DEFAULT,
            }).await.unwrap();
            assert!(!closes_now(&reader, issuer, [9; 32]).await.unwrap());

            // A recovery finding a first seal may adopt its scope and in-flight
            // bound, but never a different time, extra, missing or replaced erase.
            for (time, ordinals) in [
                (Timestamp(61), BTreeSet::from([2, 7])),
                (Timestamp(60), [2].into()),
                (Timestamp(60), [2, 7, 8].into()),
                (Timestamp(60), [2, 8].into()),
            ] {
                let issued = Issued { time, ordinals: &ordinals, units: &[[9; 32]], resolves: &[], rows_owed: false, part_of: None, rows: Rows::NONE };
                assert_eq!(ledger.publish_and_mark(9, None, issued).await.unwrap_err().code, crate::errors::ERASE_LEDGER);
                assert!(!closes_now(&reader, issuer, [9; 32]).await.unwrap());
            }
            // Nor may it close other units than the record, or resolve another family erase: every descendant would read
            // that entry as the whole erase.
            let issued = Issued { time: Timestamp(60), ordinals: &[7, 2].into(), units: &[[9; 32], [9; 32]], resolves: &[], rows_owed: false, part_of: None, rows: Rows::NONE };
            for other in [
                Issued { units: &[[8; 32], [9; 32]], ..issued },
                Issued { units: &[[8; 32]], ..issued },
                Issued { units: &[], ..issued },
                Issued { resolves: &[([4; 16], 3)], ..issued },
            ] {
                assert_eq!(ledger.publish_and_mark(9, None, other).await.unwrap_err().code, crate::errors::ERASE_LEDGER);
                assert!(!closes_now(&reader, issuer, [9; 32]).await.unwrap());
            }
            ledger.publish_and_mark(9, None, issued).await.unwrap();
            assert!(closes_now(&reader, issuer, [9; 32]).await.unwrap());
            assert!(!closes_now(&reader, issuer, [8; 32]).await.unwrap());
        })
    }

    /// A descendant learns of an erased row from the pages alone. So an entry that names fewer rows than the record, or another
    /// one, raises no mark, and a repeat over the right record does.
    #[test]
    fn a_mark_is_raised_only_over_the_rows_of_the_record() {
        crate::run(async {
            let (_raw, units) = sealed_store().await;
            let issuer = Uuid::from_u128(113);
            let (_, sealing) = sealing_handle(&units, issuer).await;
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let ledger = EraseLedger::new(Arc::clone(&units) as Arc<UnitStore>, units.as_ref().clone(), "test".into(), issuer, Some(marks.clone()));
            let (docs, notes) = (TableRef::new("public", "docs"), TableRef::new("public", "notes"));
            let row = |table: &TableRef, number: usize| (table.clone(), Iid((number as u128).to_be_bytes()), 2);
            let sealed: Vec<_> = (0..=LEDGER_PAGE_SUBJECTS).map(|number| row(&docs, number)).collect();
            let at = BTreeSet::from([(docs.clone(), Iid([4; 16]))]);
            ledger.write(sealing.as_ref(), OwedEntry {
                after: None, erase_ordinals: [2].into(), position: 9, t_e: Timestamp(60), erase_by: Timestamp(95), erased: &sealed, versions: &[], places: &at, units: &[], resolves: &[], rows_owed: false, part_of: None,
                scope: vec![issuer], inflight: EraseInflight::DEFAULT,
            }).await.unwrap();

            let ordinals = BTreeSet::from([2]);
            let longer: Vec<_> = (0..=2 * LEDGER_PAGE_SUBJECTS).map(|number| row(&docs, number)).collect();
            let other: Vec<_> = (1..=LEDGER_PAGE_SUBJECTS + 1).map(|number| row(&docs, number)).collect();
            let further: Vec<_> = sealed.iter().cloned().chain([row(&notes, 1)]).collect();
            let (elsewhere, nowhere) = (BTreeSet::from([(docs.clone(), Iid([5; 16]))]), BTreeSet::new());
            let issued = Issued {
                time: Timestamp(60), ordinals: &ordinals, units: &[], resolves: &[], rows_owed: false, part_of: None, rows: Rows { erased: &sealed, versions: &[], places: &at },
            };
            for rows in [
                Rows { erased: &longer, ..issued.rows },
                Rows { erased: &other, ..issued.rows },
                Rows { erased: &further, ..issued.rows },
                Rows { places: &elsewhere, ..issued.rows },
                Rows { places: &nowhere, ..issued.rows },
            ] {
                let refused = ledger.publish_and_mark(9, None, Issued { rows, ..issued }).await.unwrap_err();
                assert_eq!(refused.code, crate::errors::ERASE_LEDGER);
                assert_eq!(marks.read(issuer).await.unwrap().erase, None);
            }
            assert_eq!(ledger.publish_and_mark(9, None, issued).await.unwrap(), 9);
        })
    }

    /// The form of the pages is no part of what is compared. An older program that sealed one row a page, in another order,
    /// left an entry that says the same, so its mark is raised.
    #[test]
    fn a_mark_is_raised_over_pages_of_another_form() {
        crate::run(async {
            let (_raw, units) = sealed_store().await;
            let issuer = Uuid::from_u128(114);
            let (_, sealing) = sealing_handle(&units, issuer).await;
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            MaskingMarkRegisters::new(&marks.registers).open_masking_mark("test", Db(issuer)).await.unwrap();
            let ledger = EraseLedger::new(Arc::clone(&units) as Arc<UnitStore>, units.as_ref().clone(), "test".into(), issuer, Some(marks));
            let docs = TableRef::new("public", "docs");
            let cbor = |tag: &[u8], value: &dyn Fn(&mut Vec<u8>)| { let mut bytes = tag.to_vec(); value(&mut bytes); Bytes::from(bytes) };
            let pages = [
                Page { subjects: Vec::new(), versions: Vec::new(), places: vec![[4; 16]] },
                Page { subjects: vec![([2; 16], 0)], versions: Vec::new(), places: Vec::new() },
                Page { subjects: vec![([1; 16], 0)], versions: Vec::new(), places: Vec::new() },
            ];
            for (number, page) in (0..).zip(&pages) {
                let bytes = cbor(PAGE, &|out| ciborium::into_writer(page, out).unwrap());
                put_unit(sealing.as_ref(), page_key("test", issuer, 9, 0, 0, number).unwrap(), bytes).await.unwrap();
            }
            let standing = Entry {
                number: 1, erase_ordinals: BTreeSet::new(), tables: vec![(docs.clone(), 3)], t_e: Timestamp(60), erase_by: Timestamp(95), scope: vec![*issuer.as_bytes()], recovery_bucket: None,
                inflight_micros: 3_600_000_000, units: Vec::new(),
                page_set: 0, resolves: Vec::new(), rows_owed: false, part_of: None, kept_totals: BTreeSet::new(),
            };
            let bytes = cbor(ENTRY, &|out| ciborium::into_writer(&standing, out).unwrap());
            put_unit(sealing.as_ref(), entry_key("test", issuer, 9).unwrap(), bytes).await.unwrap();

            let erased = [(docs.clone(), Iid([1; 16]), 0), (docs.clone(), Iid([2; 16]), 0)];
            let places = BTreeSet::from([(docs, Iid([4; 16]))]);
            let issued = Issued {
                time: Timestamp(60), ordinals: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, rows: Rows { erased: &erased, versions: &[], places: &places },
            };
            assert_eq!(ledger.publish_and_mark(9, None, issued).await.unwrap(), 9);
        })
    }

    /// A writer stopped after a page and before its entry, and its program formed pages in another way. The next writer stores
    /// its own beside it, the entry names those, and a repeat adopts them. The page left over goes with the entry's prefix.
    #[test]
    fn a_page_of_another_form_without_an_entry_does_not_stop_the_erase() {
        crate::run(async {
            let (_raw, units) = sealed_store().await;
            let issuer = Uuid::from_u128(115);
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let ledger = EraseLedger::new(Arc::clone(&units) as Arc<UnitStore>, units.as_ref().clone(), "test".into(), issuer, Some(marks));
            let docs = TableRef::new("public", "docs");
            let erased = [(docs.clone(), Iid([1; 16]), 0), (docs.clone(), Iid([2; 16]), 0)];
            let places = BTreeSet::from([(docs.clone(), Iid([4; 16]))]);
            let mut left = PAGE.to_vec();
            ciborium::into_writer(&Page { subjects: vec![([1; 16], 0)], versions: Vec::new(), places: Vec::new() }, &mut left).unwrap();
            let (_, stopped) = sealing_handle(&units, issuer).await;
            put_unit(stopped.as_ref(), page_key("test", issuer, 9, 0, 0, 0).unwrap(), Bytes::from(left)).await.unwrap();

            for _ in 0..2 {
                let (_, sealing) = sealing_handle(&units, issuer).await;
                ledger.write(sealing.as_ref(), OwedEntry {
                    after: None, erase_ordinals: BTreeSet::new(), position: 9, t_e: Timestamp(60), erase_by: Timestamp(95), erased: &erased, versions: &[], places: &places,
                    units: &[], resolves: &[], rows_owed: false, part_of: None, scope: vec![issuer], inflight: EraseInflight::DEFAULT,
                }).await.unwrap();
            }
            let issued = Issued {
                time: Timestamp(60), ordinals: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, rows: Rows { erased: &erased, versions: &[], places: &places },
            };
            assert_eq!(ledger.publish_and_mark(9, None, issued).await.unwrap(), 9);
            let (entry, subjects) = subjects(units.as_ref(), "test", issuer, 9).await.unwrap();
            assert_eq!(entry.page_set, 1);
            assert_eq!(subjects.of(&docs), Some(&BTreeMap::from([(Iid([1; 16]), 0), (Iid([2; 16]), 0)])));
            assert_eq!(units.list(Some(&page_prefix("test", issuer, 9).unwrap())).await.unwrap().len(), 3);
        })
    }

    /// A page of a standing entry is gone before the mark. The mark is refused with the ledger's own fault, and the writer,
    /// which still has the record, puts the page back.
    #[test]
    fn a_page_lost_before_the_mark_is_put_back_from_the_record() {
        crate::run(async {
            let (raw, units) = sealed_store().await;
            let issuer = Uuid::from_u128(116);
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let ledger = EraseLedger::new(Arc::clone(&units) as Arc<UnitStore>, units.as_ref().clone(), "test".into(), issuer, Some(marks));
            let docs = TableRef::new("public", "docs");
            let erased = [(docs.clone(), Iid([1; 16]), 0)];
            let places = BTreeSet::from([(docs.clone(), Iid([4; 16]))]);
            let (_, sealing) = sealing_handle(&units, issuer).await;
            ledger.write(sealing.as_ref(), OwedEntry {
                after: None, erase_ordinals: BTreeSet::new(), position: 9, t_e: Timestamp(60), erase_by: Timestamp(95), erased: &erased, versions: &[], places: &places,
                units: &[], resolves: &[], rows_owed: false, part_of: None, scope: vec![issuer], inflight: EraseInflight::DEFAULT,
            }).await.unwrap();
            raw.remove(&page_key("test", issuer, 9, 0, 0, 1).unwrap()).await;

            let rows = Rows { erased: &erased, versions: &[], places: &places };
            let issued = Issued { time: Timestamp(60), ordinals: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, rows };
            assert_eq!(ledger.publish_and_mark(9, None, issued).await.unwrap_err().code, crate::errors::ERASE_LEDGER);
            let further = [(docs.clone(), Iid([1; 16]), 0), (docs, Iid([3; 16]), 0)];
            let (_, sealing) = sealing_handle(&units, issuer).await;
            ledger.put_lost_pages_back(sealing.as_ref(), 9, Rows { erased: &further, ..rows }).await.unwrap();
            assert_eq!(ledger.publish_and_mark(9, None, issued).await.unwrap_err().code, crate::errors::ERASE_LEDGER,
                "a writer that forms other pages puts nothing in the place of the lost one");
            ledger.put_lost_pages_back(sealing.as_ref(), 9, rows).await.unwrap();
            assert_eq!(ledger.publish_and_mark(9, None, issued).await.unwrap(), 9);
        })
    }

    #[derive(Clone, Default)]
    struct Copies(Arc<std::sync::Mutex<BTreeMap<ObjectKey, Bytes>>>);

    #[async_trait::async_trait]
    impl rtdb_unit_store::unit_store::RecoveryCopies for Copies {
        fn bucket_name(&self) -> &str { "copies" }

        async fn ship(&self, key: &ObjectKey, sealed: Bytes) -> rtdb_unit_contract::error::Result<()> {
            if *self.0.lock().unwrap().entry(key.clone()).or_insert_with(|| sealed.clone()) == sealed { return Ok(()); }
            Err(rtdb_unit_contract::error::Error::ConflictingObject(key.to_string()))
        }

        async fn read(&self, key: &ObjectKey) -> rtdb_unit_contract::error::Result<Option<Bytes>> { Ok(self.0.lock().unwrap().get(key).cloned()) }

        async fn retire(&self, key: &ObjectKey) -> rtdb_unit_contract::error::Result<()> {
            self.0.lock().unwrap().remove(key);
            Ok(())
        }
    }

    /// A writer shipped the entry and its pages and stopped before the mark. What the store then loses comes back with the
    /// shipped bytes, whatever pages the next writer's program forms.
    #[test]
    fn what_was_shipped_before_the_mark_comes_back_from_its_copy() {
        crate::run(async {
            let (raw, units) = sealed_store().await;
            let copies = Copies::default();
            let units = Arc::new(units.as_ref().clone().with_recovery_history(copies.clone()));
            let issuer = Uuid::from_u128(117);
            let docs = TableRef::new("public", "docs");
            let erased = [(docs.clone(), Iid([1; 16]), 0)];
            let places = BTreeSet::from([(docs.clone(), Iid([4; 16]))]);
            let rows = Rows { erased: &erased, versions: &[], places: &places };
            let issued = Issued { time: Timestamp(60), ordinals: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, rows };
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let ledger = EraseLedger::new(Arc::clone(&units) as Arc<UnitStore>, units.as_ref().clone(), "test".into(), issuer, Some(marks));
            let (_, sealing) = sealing_handle(&units, issuer).await;
            ledger.write(sealing.as_ref(), OwedEntry {
                after: None, erase_ordinals: BTreeSet::new(), position: 9, t_e: Timestamp(60), erase_by: Timestamp(95), erased: &erased, versions: &[], places: &places,
                units: &[], resolves: &[], rows_owed: false, part_of: None, scope: vec![issuer], inflight: EraseInflight::DEFAULT,
            }).await.unwrap();
            publish_entry_keys(units.as_ref(), "test", issuer, 9, issued).await.unwrap();

            let page = page_key("test", issuer, 9, 0, 0, 1).unwrap();
            let entry = entry_key("test", issuer, 9).unwrap();
            for lost in [&page, &entry] { raw.remove(lost).await; }
            assert!(ledger.scope_to_seal(9).await.unwrap().is_none(), "the entry came back, so none is written");
            let further = [(docs.clone(), Iid([1; 16]), 0), (docs, Iid([3; 16]), 0)];
            let (_, sealing) = sealing_handle(&units, issuer).await;
            ledger.put_lost_pages_back(sealing.as_ref(), 9, Rows { erased: &further, ..rows }).await.unwrap();
            for back in [&page, &entry] { assert_eq!(raw.read(back).await, copies.0.lock().unwrap()[back]); }
            assert_eq!(ledger.publish_and_mark(9, None, issued).await.unwrap(), 9);
        })
    }

    #[test]
    fn a_ledger_object_of_another_version_is_refused() {
        let mut page = PAGE.to_vec();
        ciborium::into_writer(&Page { subjects: Vec::new(), versions: Vec::new(), places: Vec::new() }, &mut page).unwrap();
        assert!(open_page(&page).is_ok());
        let untagged = &page[PAGE.len()..];
        for other in [untagged.to_vec(), [b"rtdb/erase-page/v2\0".as_slice(), untagged].concat(), [ENTRY, untagged].concat()] {
            assert_eq!(open_page(&other).err().unwrap().code, crate::errors::ERASE_LEDGER);
        }
        for tag in [b"".as_slice(), b"rtdb/erase-entry/v2\0", PAGE] {
            assert_eq!(tagged(ENTRY, &[tag, b"entry"].concat()).unwrap_err().code, crate::errors::ERASE_LEDGER);
        }
    }

    #[test]
    fn replacement_adopts_only_the_exact_seal_and_later_claims_still_walk() {
        crate::run(async {
            let memory = rtdb_unit_store::memory::MemoryUnits::new();
            let store = Arc::clone(memory.writer());
            let (issuer, child, later) = (Uuid::from_u128(40), Uuid::from_u128(41), Uuid::from_u128(42));
            let probe = rtdb_blob::probe::Probe::new();
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let ledger = || {
                let reader = memory.reader(|leaf| probe.decorate(leaf));
                EraseLedger::new(Arc::new(reader.clone()), reader, "test".into(), issuer, Some(marks.clone()))
            };
            let history = ObjectKey::new(format!("{}/lineage/{}/history", rtdb_unit_contract::FamilySpace::Register.prefix(), issuer.simple())).unwrap();
            rtdb_unit_store::lineage::hold_disposing_child(&store, issuer, child).await.unwrap();
            let scope = ledger().scope_to_seal(5).await.unwrap().unwrap();
            assert_eq!(scope, [issuer, child]);
            assert_eq!(marks.open(&store, issuer, 5, None).await.unwrap(), Some(1));
            write(&store, "test", issuer, 5, Timestamp(50), Timestamp(90), &[], &[], &[], &[], &scope, EraseInflight::DEFAULT)
                .await.unwrap();
            rtdb_unit_store::lineage::hold_disposing_child(&store, child, later).await.unwrap();
            let before = probe.reads_under(&history);
            assert!(before > 0);
            assert_eq!(ledger().scope_to_seal(5).await.unwrap(), None);
            assert_eq!(probe.reads_under(&history), before);
            assert_eq!(entry(&store, "test", issuer, 5).await.unwrap().scope(), scope);
            assert_eq!(ledger().scope_to_seal(6).await.unwrap().unwrap(), [issuer, child, later]);
            assert!(probe.reads_under(&history) > before);
            assert_eq!(ledger().publish_and_mark(5, None, Issued { time: Timestamp(50), ordinals: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, rows: Rows::NONE }).await.unwrap(), 5);
        })
    }

    #[test]
    fn a_racing_entry_write_adopts_the_entry_sealed_first() {
        crate::run(async {
            let (_raw, units) = sealed_store().await;
            let (issuer, forked) = (Uuid::from_u128(40), Uuid::from_u128(41));
            let (keys, sealing) = sealing_handle(&units, issuer).await;
            let erased = [(TableRef::new("public", "docs"), Iid([1; 16]), 0)];
            let first = EraseInflight::DEFAULT;
            let racing = EraseInflight::recorded(Duration::from_secs(2 * 60 * 60)).unwrap();
            write(sealing.as_ref(), "test", issuer, 5, Timestamp(50), Timestamp(90), &erased, &[], &[], &[], &[issuer], first)
                .await.unwrap();
            keys.publish().await.unwrap();
            write(sealing.as_ref(), "test", issuer, 5, Timestamp(50), Timestamp(90), &erased, &[], &[], &[], &[issuer, forked], racing)
                .await.unwrap();

            let standing = entry(units.as_ref(), "test", issuer, 5).await.unwrap();
            assert_eq!(standing.scope(), vec![issuer]);
            assert_eq!(standing.inflight().unwrap(), first);
            assert_eq!((standing.t_e, standing.erase_by), (Timestamp(50), Timestamp(90)));
        })
    }

    #[test]
    fn the_one_ledger_writer_writes_the_owed_entry_and_publishes_it_before_naming_it() {
        crate::run(async {
            let (_raw, units) = sealed_store().await;
            let issuer = Uuid::from_u128(50);
            let (_, sealing) = sealing_handle(&units, issuer).await;
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let ledger = EraseLedger::new(Arc::clone(&units) as Arc<UnitStore>, units.as_ref().clone(), "test".into(), issuer, Some(marks));
            let docs = TableRef::new("public", "docs");
            let erased = [(docs.clone(), Iid([3; 16]), 2)];
            let at = BTreeSet::from([(docs.clone(), Iid([4; 16])), (TableRef::new("public", "notes"), Iid([5; 16]))]);
            ledger.write(sealing.as_ref(), OwedEntry {
                after: None, erase_ordinals: [2, 7].into(), position: 9, t_e: Timestamp(60), erase_by: Timestamp(95), erased: &erased, versions: &[], places: &at, units: &[[9; 32], [9; 32]], resolves: &[], rows_owed: false, part_of: None,
                scope: vec![issuer], inflight: EraseInflight::DEFAULT,
            }).await.unwrap();
            assert_eq!(places(units.as_ref(), "test", issuer, 9).await.unwrap(), at);
            assert_eq!(subjects(units.as_ref(), "test", issuer, 9).await.unwrap().1.table_refs(), BTreeSet::from([docs]), "a place is no subject");
            let rows = Rows { erased: &erased, versions: &[], places: &at };
            let issued = Issued { time: Timestamp(60), ordinals: &[2, 7].into(), units: &[[9; 32], [9; 32]], resolves: &[], rows_owed: false, part_of: None, rows };
            assert_eq!(ledger.publish_and_mark(9, None, issued).await.unwrap(), 9);
            assert_eq!(ledger.listed().await.unwrap(), vec![9]);
            let (standing, subjects) = super::subjects(units.as_ref(), "test", issuer, 9).await.unwrap();
            assert_eq!(standing.erase_ordinals, [2, 7].into());
            assert_eq!((standing.t_e, standing.erase_by, standing.scope()), (Timestamp(60), Timestamp(95), vec![issuer]));
            assert_eq!(subjects.of(&TableRef::new("public", "docs")), Some(&BTreeMap::from([(Iid([3; 16]), 2)])));
            assert_eq!(standing.units, vec![[9; 32]], "the entry names each closed unit once, by digest");
        })
    }

    #[test]
    fn image_review_reads_each_part_once_and_keeps_rows_separate_from_places() -> Result<()> {
        crate::run(async {
            let memory = rtdb_unit_store::memory::MemoryUnits::new();
            let probe = rtdb_blob::probe::Probe::new();
            let store = memory.reader(|leaf| probe.decorate(leaf));
            let (issuer, member) = (Uuid::from_u128(51), Uuid::from_u128(52));
            let (docs, notes) = (TableRef::new("public", "docs"), TableRef::new("public", "notes"));
            let keys = LineageKeys::derive(&[0x5a; 32])?;
            let whole = keys.binary_iid(&docs, b"whole");
            let exact = keys.binary_iid(&docs, b"exact");
            let mark = EraseMark { time: Timestamp(10), version: 1, ordinal: 0 };
            let versions = [(docs.clone(), whole, mark), (docs.clone(), exact, mark), (docs.clone(), exact, EraseMark { ordinal: 1, ..mark })];
            let at = BTreeSet::from([(docs.clone(), keys.change_place(&docs, b"here")), (notes.clone(), keys.change_place(&notes, b"there"))]);
            write_entry(
                memory.writer(), "test", issuer, 4, 1, Timestamp(20), Timestamp(90), &[(docs.clone(), whole, 2)], &versions, &at,
                &[], &[], &[issuer, member], EraseInflight::DEFAULT, BTreeSet::new(), BTreeSet::new(), false, None,
            ).await?;
            write(memory.writer(), "test", member, 8, Timestamp(30), Timestamp(90),
                &[], &[(docs.clone(), keys.binary_iid(&docs, b"member"), mark)], &[], &[], &[member], EraseInflight::DEFAULT).await?;
            let entries = [(issuer, 4), (member, 8)];
            let head = ObjectKey::new(format!("{}/rtdb/domain/test/domain-mutable/rtdb-erase-ledger/erase-retirement-head/{}",
                rtdb_unit_contract::FamilySpace::Register.prefix(), member.simple()))?;
            let named = named_rows_and_places(&store, "test", &entries, keys.clone()).await?;
            assert_eq!(probe.reads_under(&head), 2);
            for (db, position, pages) in [(issuer, 4, 4), (member, 8, 1)] {
                assert_eq!(probe.reads_under(&Raw::at(&entry_key("test", db, position)?)), 1);
                assert_eq!(probe.reads_under(&Raw::at(&page_prefix("test", db, position)?)), pages);
            }
            assert!(named.names(&docs, b"here") && named.names(&notes, b"there"));
            assert!(!named.names(&docs, b"there"));
            let rows = named.rows().unwrap();
            assert_eq!(rows.tables().collect::<Vec<_>>(), [&docs]);
            assert!(rows.names(&docs, b"whole") && rows.names(&docs, b"exact") && rows.names(&docs, b"member"));
            assert!(!rows.names(&docs, b"other"));
            let empty = named_rows_and_places(&store, "test", &[], keys.clone()).await?;
            assert!(empty.rows().unwrap().is_empty() && !empty.names(&docs, b"here"));

            let last = page_key("test", member, 8, 0, 0, 0)?;
            probe.fail_next_read(&last.to_string(), rtdb_unit_contract::error::Error::Task("stopped".into()));
            let refused = named_rows_and_places(&store, "test", &entries, keys.clone()).await.err().unwrap();
            assert_eq!(refused.code, rtdb_unit_contract::error::TASK);
            assert_eq!(probe.reads_under(&head), 4);
            retirement::tests::plant(memory.writer(), "test", member, None,
                retirement::Retirement { through: 8, floor: 9, digest: [1; 32], entries: 1 }).await;
            let refused = named_rows_and_places(&store, "test", &entries, keys).await.err().unwrap();
            assert_eq!(refused.code, crate::errors::ERASE_RETIRED);
            Ok(())
        })
    }

    #[test]
    fn a_sealed_entry_with_retired_fields_refuses_before_advancing_the_mark() {
        crate::run(async {
            let (_raw, units) = sealed_store().await;
            let issuer = Uuid::from_u128(50);
            let (keys, sealing) = sealing_handle(&units, issuer).await;
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let ledger = EraseLedger::new(Arc::clone(&units), units.as_ref().clone(), "test".into(), issuer, Some(marks));
            let base = Entry {
                number: 1, erase_ordinals: BTreeSet::new(), tables: Vec::new(), t_e: Timestamp(60), erase_by: Timestamp(95), scope: vec![*issuer.as_bytes()], recovery_bucket: None,
                inflight_micros: 3_600_000_000, units: vec![[9; 32]],
                page_set: 0, resolves: Vec::new(), rows_owed: false, part_of: None, kept_totals: BTreeSet::new(),
            };
            use ciborium::value::Value;
            for (index, field) in ["shards", "anchors", "scoped_partitions", "confirmed_kept_totals"].into_iter().enumerate() {
                let at = index as u64 + 9;
                let Value::Map(mut body) = Value::serialized(&base).unwrap() else { panic!("entry is a map") };
                body.push((Value::Text(field.into()), Value::Array(Vec::new())));
                let mut bytes = ENTRY.to_vec();
                ciborium::into_writer(&Value::Map(body), &mut bytes).unwrap();
                put_unit(sealing.as_ref(), entry_key("test", issuer, at).unwrap(), Bytes::from(bytes)).await.unwrap();
                keys.publish().await.unwrap();
                assert_eq!(ledger.scope_to_seal(at).await.unwrap_err().code, crate::errors::ERASE_LEDGER);
                let issued = Issued { time: base.t_e, ordinals: &base.erase_ordinals, units: &base.units, resolves: &[], rows_owed: false, part_of: None, rows: Rows::NONE };
                assert_eq!(ledger.publish_and_mark(at, None, issued).await.unwrap_err().code, crate::errors::ERASE_LEDGER);
            }
        })
    }

    #[test]
    fn the_ledger_inventory_keeps_the_whole_walk_and_refuses_a_malformed_last_page() -> Result<()> {
        crate::run(async {
            let (raw, store) = sealed_store().await;
            let issuer = Uuid::from_u128(53);
            let count = rtdb_blob::DEFAULT_LIST_PAGE_LIMIT as u64 + 3;
            for position in (0..count).rev() {
                raw.plant(&entry_key("test", issuer, position)?, Bytes::new()).await;
            }
            raw.plant(&page_key("test", issuer, 0, 0, 0, 0)?, Bytes::new()).await;
            let before = rtdb_blob::Observed::now();
            let listed = stored_listing(&store, "test", issuer).await?;
            assert!(listed.since().follows(before));
            assert!(!listed.since().follows(rtdb_blob::Observed::now()));
            assert_eq!(listed.into_value(), (0..count).collect::<Vec<_>>());
            assert!(stored_positions(&store, "test", Uuid::from_u128(54)).await?.is_empty());
            for name in ["ffffffffffffffff/extra", "zzzzzzzzzzzzzzzz"] {
                let key = entries("test", issuer)?.object(name)?;
                raw.plant(&key, Bytes::new()).await;
                let refused = stored_listing(&store, "test", issuer).await.unwrap_err();
                assert_eq!(refused.code, crate::errors::ERASE_LEDGER);
                raw.remove(&key).await;
            }
            Ok(())
        })
    }

    #[test]
    fn opened_siblings_cancel_bases_in_any_order_even_across_repeats() {
        use PunctureMarker::{Base, Logged};
        for reverse in [false, true] {
            let mut markers = [Base(9), Logged(4), Base(3), Base(4), Logged(3), Base(3), Base(1), Base(1), Logged(7)];
            if reverse { markers.reverse(); }
            let mut pending = PendingPunctures::default();
            for marker in markers { pending.record(marker); }
            assert_eq!(pending.logged, BTreeSet::from([3, 4, 7]));
            assert_eq!(pending.unlogged, BTreeSet::from([1, 9]));
        }
    }

    #[test]
    fn a_puncture_walk_opens_only_relevant_names_in_order_across_pages() -> Result<()> {
        crate::run(async {
            let (raw, units) = sealed_store().await;
            let (issuer, other, asking) = (Uuid::from_u128(55), Uuid::from_u128(56), LoggingDatabase(Uuid::from_u128(57)));
            let directory = punctured_prefix("test", issuer)?;
            let last = rtdb_blob::DEFAULT_LIST_PAGE_LIMIT as u64;
            for position in 0..last {
                let sibling = directory.object(format!("{position:016x}/{}", other.simple()))?;
                raw.plant(&sibling, Bytes::new()).await;
            }
            let (keys, sealing) = sealing_handle(&units, issuer).await;
            record_punctured(&sealing, "test", issuer, 0).await?;
            record_punctured(&sealing, "test", issuer, last).await?;
            record_logged_puncture(&sealing, "test", issuer, last, asking).await?;
            keys.publish().await.unwrap();
            let owed = unlogged_punctures(&units, "test", issuer, asking).await?;
            assert_eq!(owed.into_iter().collect::<Vec<_>>(), vec![0]);

            let bad_name = directory.object("zzzzzzzzzzzzzzzz")?;
            raw.plant(&bad_name, Bytes::new()).await;
            let refused = unlogged_punctures(&units, "test", issuer, asking).await.unwrap_err();
            assert_eq!(refused.code, crate::errors::ERASE_LEDGER);
            let bad_body = directory.object(format!("{:016x}/{}", last + 1, asking.0.simple()))?;
            raw.plant(&bad_body, Bytes::new()).await;
            let earlier = unlogged_punctures(&units, "test", issuer, asking).await.unwrap_err();
            assert!(matches!(earlier.code.name, "rtdb.storage/corrupt-unit" | "rtdb.storage/malformed-unit"), "{earlier:?}");
            Ok(())
        })
    }

    #[test]
    fn unlogged_punctures_rejects_a_plaintext_plant_at_the_asking_databases_sibling() {
        crate::run(async {
            let (raw, units) = sealed_store().await;
            let (issuer, asking) = (Uuid::from_u128(10), Uuid::from_u128(11));
            let (keys, sealing) = sealing_handle(&units, issuer).await;
            record_punctured(sealing.as_ref(), "test", issuer, 7).await.unwrap();
            keys.publish().await.unwrap();

            let sibling = ObjectKey::new(format!("{}/{:016x}/{}", punctured_prefix("test", issuer).unwrap(), 7u64, asking.simple())).unwrap();
            raw.plant(&sibling, Bytes::new()).await;

            let err = unlogged_punctures(units.as_ref(), "test", issuer, LoggingDatabase(asking)).await.unwrap_err();
            assert!(matches!(err.code.name, "rtdb.storage/corrupt-unit" | "rtdb.storage/malformed-unit"), "{err:?}");
        })
    }

    #[test]
    fn unlogged_punctures_rejects_a_sealed_unit_copied_from_another_sibling_name() {
        crate::run(async {
            let (raw, units) = sealed_store().await;
            let (issuer, other, asking) = (Uuid::from_u128(20), Uuid::from_u128(21), Uuid::from_u128(22));
            let (keys, sealing) = sealing_handle(&units, issuer).await;
            record_punctured(sealing.as_ref(), "test", issuer, 9).await.unwrap();
            record_logged_puncture(sealing.as_ref(), "test", issuer, 9, LoggingDatabase(other)).await.unwrap();
            keys.publish().await.unwrap();

            let src = ObjectKey::new(format!("{}/{:016x}/{}", punctured_prefix("test", issuer).unwrap(), 9u64, other.simple())).unwrap();
            let dst = ObjectKey::new(format!("{}/{:016x}/{}", punctured_prefix("test", issuer).unwrap(), 9u64, asking.simple())).unwrap();
            let ciphertext = raw.read(&src).await;
            raw.plant(&dst, ciphertext).await;

            let err = unlogged_punctures(units.as_ref(), "test", issuer, LoggingDatabase(asking)).await.unwrap_err();
            assert!(matches!(err.code.name, "rtdb.storage/corrupt-unit" | "rtdb.storage/malformed-unit"), "{err:?}");
        })
    }

    #[test]
    fn unlogged_punctures_passes_over_another_databases_sibling_unopened() {
        crate::run(async {
            let (raw, units) = sealed_store().await;
            let (issuer, other, asking) = (Uuid::from_u128(30), Uuid::from_u128(31), Uuid::from_u128(32));
            let (keys, sealing) = sealing_handle(&units, issuer).await;
            record_punctured(sealing.as_ref(), "test", issuer, 12).await.unwrap();
            keys.publish().await.unwrap();

            let other_sibling = ObjectKey::new(format!("{}/{:016x}/{}", punctured_prefix("test", issuer).unwrap(), 12u64, other.simple())).unwrap();
            raw.plant(&other_sibling, Bytes::from_static(b"unopenable plant for another db")).await;

            let unlogged = unlogged_punctures(units.as_ref(), "test", issuer, LoggingDatabase(asking)).await.unwrap();
            assert_eq!(unlogged.iter().collect::<Vec<_>>(), vec![12]);
        })
    }

    #[test]
    fn unlogged_punctures_omits_a_deleted_base_without_error() {
        crate::run(async {
            let (raw, units) = sealed_store().await;
            let (issuer, asking) = (Uuid::from_u128(40), Uuid::from_u128(41));
            let (keys, sealing) = sealing_handle(&units, issuer).await;
            record_punctured(sealing.as_ref(), "test", issuer, 15).await.unwrap();
            keys.publish().await.unwrap();

            let base = ObjectKey::new(format!("{}/{:016x}", punctured_prefix("test", issuer).unwrap(), 15u64)).unwrap();
            let left = async |database, swept, unfinished| {
                puncture_left(&units, "test", issuer, 15, LoggingDatabase(database), swept, unfinished).await.unwrap()
            };
            assert_eq!(left(asking, 0, false).await, PunctureLeft::Record);
            raw.remove(&base).await;
            assert_eq!(left(asking, 0, false).await, PunctureLeft::Nothing);
            assert_eq!(left(asking, 1, false).await, PunctureLeft::MarkerAndRecord);
            assert_eq!(left(asking, 0, true).await, PunctureLeft::MarkerAndRecord, "a pass stopped before it wrote the base");
            let (keys, sealing) = sealing_handle(&units, issuer).await;
            record_logged_puncture(&sealing, "test", issuer, 15, LoggingDatabase(asking)).await.unwrap();
            keys.publish().await.unwrap();
            assert_eq!(left(asking, 1, false).await, PunctureLeft::Nothing);
            assert_eq!(left(issuer, 1, false).await, PunctureLeft::MarkerAndRecord);

            let unlogged = unlogged_punctures(units.as_ref(), "test", issuer, LoggingDatabase(asking)).await.unwrap();
            assert!(unlogged.is_empty());
        })
    }

    #[test]
    fn unlogged_punctures_aborts_on_malformed_or_extra_segment_keys() {
        crate::run(async {
            let (raw, units) = sealed_store().await;
            let (issuer, asking) = (Uuid::from_u128(50), Uuid::from_u128(51));
            let extra = ObjectKey::new(format!("{}/{:016x}/{}/extra", punctured_prefix("test", issuer).unwrap(), 1u64, asking.simple())).unwrap();
            raw.plant(&extra, Bytes::new()).await;

            let err = unlogged_punctures(units.as_ref(), "test", issuer, LoggingDatabase(asking)).await.unwrap_err();
            assert_eq!(err.code.name, "rtdb.multi/erase-ledger");
        })
    }

    #[test]
    fn a_reader_that_read_no_ledger_gives_no_answer_and_an_empty_ledger_was_read() -> Result<()> {
        crate::run(async {
            let fresh = Uuid::from_u128(70);
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let reader = ErasureReader::new(rtdb_unit_store::memory::writer(), "test".into(), fresh, Some(marks));
            assert!(reader.reading().is_none());
            assert_eq!(reader.require_reading().unwrap_err().code, crate::errors::ERASES_UNREAD);
            assert!(reader.confirmed_masks(&[fresh]).await?.is_none());

            reader.refresh(line(&[fresh]), AncestorMarks::Fresh).await?;
            let read = reader.require_reading()?;
            assert_eq!(read.mark(), &LedgerMark(vec![(*fresh.as_bytes(), None)]), "its ledger was read and holds no entry");
            assert!(!read.erasures().has_unresolved());

            reader.owe_from_birth(&[AppliedClosure {
                issuer: Uuid::from_u128(71), position: 17,
                erase: FamilyEraseEffect {
                    t_e: Timestamp(5), erase_by: Timestamp(50), inflight_micros: 3_600_000_000, units: [[7; 32]].into(),
                },
            }])?;
            assert_eq!(reader.require_reading().unwrap_err().code, crate::errors::ERASES_UNREAD, "the reading before it misses the new debt");
            reader.refresh(line(&[fresh]), AncestorMarks::Fresh).await?;
            assert!(reader.require_reading()?.erasures().closes_in_memory(&[7; 32]));
            Ok(())
        })
    }

    /// Unrun. Only the pages of the asked table are read, and an entry that does not open is never "no erase".
    #[test]
    fn rows_left_in_the_ledger_are_read_by_table_or_are_not_known() {
        crate::run(async {
            let (store, issuer) = (rtdb_unit_store::memory::writer(), Uuid::from_u128(72));
            let (docs, notes) = (TableRef::new("public", "docs"), TableRef::new("public", "notes"));
            write(store.as_ref(), "test", issuer, 4, Timestamp(10), Timestamp(20), &[(docs.clone(), Iid([1; 16]), 0), (notes.clone(), Iid([2; 16]), 0)],
                &[], &[], &[], &[issuer], EraseInflight::default()).await.unwrap();
            let reader = ErasureReader::new(store, "test".into(), issuer, None);
            let (_, read) = reader.left_out_rows(*issuer.as_bytes(), 4, Some(&[docs.clone()].into())).await.unwrap();
            assert_eq!(read.tables.keys().collect::<Vec<_>>(), [&docs]);
            let (_, read) = reader.left_out_rows(*issuer.as_bytes(), 4, None).await.unwrap();
            assert_eq!(read.tables.keys().collect::<Vec<_>>(), [&docs, &notes]);
            assert_eq!(reader.left_out_rows(*issuer.as_bytes(), 5, None).await.unwrap_err().code, rtdb_domain::errors::ERASES_NOT_KNOWN);
        })
    }

    /// Unrun. The entry at 4 is settled and the one at 9 is not.
    #[test]
    fn an_opening_leaves_settled_rows_only_over_a_root_that_the_marker_admits_and_never_more_later() {
        crate::run(async {
            use crate::settled::{NoOlderUploads, ReadRoots, Review, Step, raise};

            let (store, issuer) = (rtdb_unit_store::memory::writer(), Uuid::from_u128(74));
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let (docs, models, unit) = (TableRef::new("public", "docs"), rtdb_index::generation::router_models_table(), [7; 32]);
            for position in [4, 9] {
                let row = Iid([position as u8; 16]);
                write(store.as_ref(), "test", issuer, position, Timestamp(position as i64), Timestamp(80), &[(docs.clone(), row, 0), (models.clone(), row, 0)],
                    &[], &[unit], &[], &[issuer], EraseInflight::default()).await.unwrap();
                marks.advance(&store, issuer, position).await.unwrap();
            }
            let root = |at: u64| Root { at, digest: [at as u8; 32] };
            // The first marker names roots 6 and 7. Root 2 is older than both, and no marker names it.
            let settle = async |position, number, roots: &[Root]| {
                let review = [Step::Receipt, Step::Sources, Step::Images, Step::Family].into_iter()
                    .fold(Review::of(position, number), |review, step| review.passed(step, true).unwrap());
                let family = vec![ReadRoots::of(issuer, roots.to_vec(), NoOlderUploads::of(false, &[], false).unwrap())];
                assert!(raise(store.as_ref(), store.as_ref(), "test", issuer, review, family).await.unwrap().is_some());
            };
            let open = async |at: u64, published: Result<bool>| {
                let reader = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), issuer, Some(marks.clone()));
                reader.leave_settled(&[issuer], Some(root(at)), std::future::ready(published)).await;
                let masks = reader.refresh(line(&[issuer]), AncestorMarks::Fresh).await.unwrap();
                assert!(masks.closes_in_memory(&unit), "a closed unit stays closed");
                (reader, masks)
            };
            assert!(open(8, Ok(true)).await.1.left_out(None).is_empty(), "nothing is settled");
            settle(4, 1, &[root(6), root(7)]).await;
            let (reader, short) = open(8, Ok(true)).await;
            assert_eq!(short.left_out(None), [(issuer.into_bytes(), 4)].into());
            assert!(short.table(&models).unwrap().mark(Iid([4; 16])).is_some() && short.named_rows(&models, |_| true).is_ok(), "a lifecycle row may name the model");
            assert!(short.hold_erase_at(&[], 4) && short.table(&docs).unwrap().mark(Iid([9; 16])).is_some());
            assert_eq!(open(6, Ok(false)).await.1.left_out(None), short.left_out(None), "the marker names the root itself");
            for (at, published) in [(8, Ok(false)), (8, Err(Anomaly::gone("the register does not answer"))), (2, Ok(true))] {
                let whole = open(at, published).await.1;
                assert!(whole.left_out(None).is_empty() && whole.table(&docs).unwrap().mark(Iid([4; 16])).is_some());
                assert_eq!(whole.read_fingerprint(), short.read_fingerprint(), "no cursor ends because rows were left out");
            }
            settle(9, 2, &[root(8)]).await;
            reader.leave_settled(&[issuer], Some(root(8)), std::future::ready(Ok(true))).await;
            let later = reader.refresh(line(&[issuer]), AncestorMarks::Fresh).await.unwrap();
            assert_eq!(later.left_out(None), [(issuer.into_bytes(), 4)].into(), "an open database leaves out no more");
            // The same reader goes on with another root: the answer about root 8 does not fit it, and the short ledger goes.
            for other in [Some(root(2)), None] {
                let (reader, short) = open(8, Ok(true)).await;
                assert_eq!(short.left_out(None).len(), 2);
                for position in [4, 9] {
                    assert!(short.table(&models).unwrap().mark(Iid([position; 16])).is_some());
                }
                reader.leave_settled(&[issuer], other, std::future::ready(Ok(true))).await;
                let whole = reader.refresh(line(&[issuer]), AncestorMarks::Fresh).await.unwrap();
                assert!(whole.left_out(None).is_empty() && whole.table(&docs).unwrap().mark(Iid([4; 16])).is_some());
                // A filtered fork is then born from root 8, while a head over the other root is still open.
                reader.leave_settled(&[issuer], Some(root(8)), std::future::ready(Ok(true))).await;
                assert_eq!(reader.left_through(issuer), None, "a later root leaves out no more, also where the ledger is read again");
            }
        })
    }

    #[test]
    fn birth_masks_reuse_only_the_complete_projection_and_reject_partial_replacement() -> Result<()> {
        crate::run(async {
            let member = Uuid::from_u128(1);
            let reader = ErasureReader::new(rtdb_unit_store::memory::writer(), "test".into(), member, None);
            let closure = |issuer, unit| AppliedClosure {
                issuer: Uuid::from_u128(issuer), position: 17,
                erase: FamilyEraseEffect {
                    t_e: Timestamp(5), erase_by: Timestamp(50), inflight_micros: 3_600_000_000, units: [[unit; 32]].into(),
                },
            };
            let a = closure(2, 7);
            let b = closure(5, 8);
            reader.owe_from_birth(&[a.clone(), b.clone()])?;
            let first = reader.refresh(line(&[member]), AncestorMarks::Fresh).await?;
            reader.owe_from_birth(&[a, b.clone()])?;
            assert!(Arc::ptr_eq(&first, reader.reading().unwrap().erasures()));
            let mut invalid = b.clone();
            invalid.erase.units.clear();
            assert!(reader.owe_from_birth(&[closure(4, 7), invalid]).is_err());
            assert!(Arc::ptr_eq(&first, reader.reading().unwrap().erasures()));
            let mut changed = closure(4, 7);
            reader.owe_from_birth(&[changed.clone(), b.clone()])?;
            assert!(reader.reading().is_none());
            let next = reader.refresh(line(&[member]), AncestorMarks::Fresh).await?;
            assert!(next.inherited_unit_masks_advanced_since(&first));
            changed.erase.erase_by = Timestamp(49);
            reader.owe_from_birth(&[changed, b])?;
            assert!(reader.reading().is_none());
            let final_masks = reader.refresh(line(&[member]), AncestorMarks::Fresh).await?;
            assert!(final_masks.closed_due().any(|pair| pair == ([7; 32], Timestamp(49))));
            Ok(())
        })
    }

    #[test]
    fn erasure_reader_refreshes_incrementally_and_remasks_moved_ancestors() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), clock);
            let (parent, child) = (Uuid::from_u128(60), Uuid::from_u128(61));
            let docs = TableRef::new("public", "docs");
            let first = Iid([1; 16]);
            let second = Iid([2; 16]);
            write(store.as_ref(), "test", parent, 1, Timestamp(10), Timestamp(20), &[(docs.clone(), first, 0)], &[], &[], &[], &[parent, child], EraseInflight::default())
                .await.unwrap();
            marks.advance(&store, parent, 1).await.unwrap();

            let reader = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), child, Some(marks.clone()));
            let erasures = reader.refresh(line(&[child, parent]), AncestorMarks::Fresh).await.unwrap();
            let captured = reader.reading().unwrap().mark().clone();
            assert!(erasures.erases(&docs, first, Timestamp(10), 0, 0));
            assert!(!erasures.erases(&docs, second, Timestamp(15), 0, 0));
            assert!(reader.remasked(&captured, &erasures).await.unwrap().is_none());

            write(store.as_ref(), "test", parent, 2, Timestamp(15), Timestamp(25), &[(docs.clone(), second, 0)], &[], &[], &[], &[parent, child], EraseInflight::default())
                .await.unwrap();
            marks.advance(&store, parent, 2).await.unwrap();

            let remasked = reader.remasked(&captured, &erasures).await.unwrap().unwrap();
            assert!(remasked.erases(&docs, first, Timestamp(10), 0, 0));
            assert!(remasked.erases(&docs, second, Timestamp(15), 0, 0));
        })
    }

    #[test]
    fn refresh_opens_only_the_ledger_suffix_and_publishes_all_ledgers_together() {
        crate::run(async {
            let memory = rtdb_unit_store::memory::MemoryUnits::new();
            let probe = rtdb_blob::probe::Probe::new();
            let store = Arc::new(memory.reader(|leaf| probe.decorate(leaf)));
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let (parent, child) = (Uuid::from_u128(62), Uuid::from_u128(63));
            let docs = TableRef::new("public", "docs");
            let (first, second, third) = (Iid([1; 16]), Iid([2; 16]), Iid([3; 16]));
            write(memory.writer(), "test", parent, 1, Timestamp(10), Timestamp(20), &[(docs.clone(), first, 0)],
                &[], &[], &[], &[parent, child], EraseInflight::default()).await.unwrap();
            marks.advance(memory.writer(), parent, 1).await.unwrap();
            let reader = ErasureReader::new(store, "test".into(), child, Some(marks.clone()));
            let chain = [child, parent];
            assert!(reader.reading().is_none());
            let initial = reader.refresh(line(&chain), AncestorMarks::Fresh).await.unwrap();
            let initial_mark = reader.reading().unwrap().mark().clone();
            let original = reader.reading().unwrap();
            let held = reader.confirmed_masks(&chain).await.unwrap().unwrap();
            assert!(Arc::ptr_eq(&initial, held.erasures()));
            assert!(std::ptr::eq(original.mark(), held.mark()));
            assert_eq!(&initial_mark, held.mark());
            assert!(reader.confirmed_masks(&[child]).await.unwrap().is_none());
            let first_key = Raw::at(&entry_key("test", parent, 1).unwrap());
            let first_page = Raw::at(&page_key("test", parent, 1, 0, 0, 0).unwrap());
            let entry_reads = probe.reads_under(&first_key);
            let page_reads = probe.reads_under(&first_page);
            assert!(entry_reads > 0 && page_reads > 0);

            for (database, position, iid) in [(parent, 4, second), (child, 7, third)] {
                write(memory.writer(), "test", database, position, Timestamp(20), Timestamp(30), &[(docs.clone(), iid, 0)],
                    &[], &[], &[], &[database], EraseInflight::default()).await.unwrap();
                marks.advance(memory.writer(), database, position).await.unwrap();
            }
            assert!(reader.confirmed_masks(&chain).await.unwrap().is_none());
            assert_eq!(reader.reading().unwrap().mark(), &initial_mark);
            let new_key = Raw::at(&entry_key("test", parent, 4).unwrap());
            let new_page = Raw::at(&page_key("test", parent, 4, 0, 0, 0).unwrap());
            let parent_head = ObjectKey::new(format!("{}/rtdb/domain/test/domain-mutable/rtdb-erase-ledger/erase-retirement-head/{}", rtdb_unit_contract::FamilySpace::Register.prefix(), parent.simple())).unwrap();
            let (new_entry_reads, new_page_reads) = (probe.reads_under(&new_key), probe.reads_under(&new_page));
            let head_reads = probe.reads_under(&parent_head);
            let refreshed = reader.refresh(line(&chain), AncestorMarks::Fresh).await.unwrap();
            let current = reader.reading().unwrap();
            assert!(Arc::ptr_eq(original.erasures(), &initial));
            assert_eq!(original.mark(), &initial_mark);
            assert!(!std::ptr::eq(original.mark(), current.mark()));
            assert!(Arc::ptr_eq(current.erasures(), &refreshed));
            assert_eq!(current.mark().newest(*parent.as_bytes()), Some(4));
            assert_eq!(current.mark().newest(*child.as_bytes()), Some(7));
            for iid in [first, second, third] {
                assert!(refreshed.erases(&docs, iid, Timestamp(10), 0, 0));
            }
            assert_eq!(probe.reads_under(&first_key), entry_reads);
            assert_eq!(probe.reads_under(&first_page), page_reads);
            assert!(probe.reads_under(&new_key) > new_entry_reads);
            assert!(probe.reads_under(&new_page) > new_page_reads);
            assert_eq!(probe.reads_under(&parent_head), head_reads + 2);

            let steady = reader.refresh(line(&chain), AncestorMarks::Fresh).await.unwrap();
            assert!(Arc::ptr_eq(&refreshed, &steady));
            assert_eq!(probe.reads_under(&parent_head), head_reads + 3);
        })
    }

    fn line(chain: &[Uuid]) -> std::future::Ready<Result<Vec<Uuid>>> { std::future::ready(Ok(chain.to_vec())) }

    /// Two databases, each with one erase in its ledger, and a reader of `child` that holds both ledgers.
    async fn two_ledgers() -> Result<(ErasureReader, Uuid, Uuid)> {
        let store = rtdb_unit_store::memory::writer();
        let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
        let (parent, child) = (Uuid::from_u128(66), Uuid::from_u128(67));
        for (database, position, unit) in [(parent, 1, 4), (child, 2, 5)] {
            write(store.as_ref(), "test", database, position, Timestamp(10), Timestamp(20), &[], &[], &[[unit; 32]], &[], &[database], EraseInflight::default())
                .await?;
            marks.advance(store.as_ref(), database, position).await?;
        }
        let reader = ErasureReader::new(store, "test".into(), child, Some(marks));
        reader.refresh(line(&[child, parent]), AncestorMarks::Fresh).await?;
        Ok((reader, child, parent))
    }

    #[test]
    fn confirming_and_refreshing_an_unchanged_chain_share_only_its_captured_ledgers() -> Result<()> {
        crate::run(async {
            let (reader, child, parent) = two_ledgers().await?;
            let chain = [child, parent];
            let (original, before) = reader.snapshot_confirmed(&chain).unwrap();
            let held = reader.refresh(line(&chain), AncestorMarks::Fresh).await?;
            let (same, after) = reader.snapshot_confirmed(&chain).unwrap();
            assert!(Arc::ptr_eq(&before, &after));
            assert!(Arc::ptr_eq(&held, original.erasures()) && reader.still_reads(&same));

            reader.refresh(line(&[child]), AncestorMarks::Fresh).await?;
            let (current, shorter) = reader.snapshot_confirmed(&[child]).unwrap();
            assert!(!reader.still_reads(&original));
            assert!(reader.snapshot_confirmed(&chain).is_none());
            assert!(before.contains_key(&parent) && !shorter.contains_key(&parent));
            assert!(original.erasures().closes_in_memory(&[4; 32]));
            assert!(!current.erasures().closes_in_memory(&[4; 32]));
            Ok(())
        })
    }

    #[test]
    fn a_refresh_answers_with_every_ledger_of_its_chain_although_another_one_dropped_it_meanwhile() -> Result<()> {
        crate::run(async {
            let (reader, child, parent) = two_ledgers().await?;
            let masks = reader.refresh(async {
                let shorter = reader.refresh(line(&[child]), AncestorMarks::Fresh).await?;
                assert!(!shorter.closes_in_memory(&[4; 32]));
                Ok(vec![child, parent])
            }, AncestorMarks::Fresh).await?;
            assert!(masks.closes_in_memory(&[4; 32]) && masks.closes_in_memory(&[5; 32]));
            Ok(())
        })
    }

    #[test]
    fn a_refresh_that_began_earlier_takes_no_ledger_from_the_shared_reading() -> Result<()> {
        crate::run(async {
            let (reader, child, parent) = two_ledgers().await?;
            let masks = reader.refresh(async {
                reader.refresh(line(&[child, parent]), AncestorMarks::Fresh).await?;
                Ok(vec![child])
            }, AncestorMarks::Fresh).await?;
            assert!(!masks.closes_in_memory(&[4; 32]) && masks.closes_in_memory(&[5; 32]));
            assert!(reader.require_reading()?.erasures().closes_in_memory(&[4; 32]));

            let refused = reader.refresh(async {
                reader.refresh(line(&[child, parent]), AncestorMarks::Fresh).await?;
                Err(corrupt("the chain could not be read"))
            }, AncestorMarks::Fresh).await;
            assert_eq!(refused.unwrap_err().code, crate::errors::ERASE_LEDGER);
            Ok(())
        })
    }

    #[test]
    fn a_refresh_reuses_the_listing_and_only_adopts_positions_above_its_capture() -> Result<()> {
        crate::run(async {
            let db = Uuid::from_u128(77);
            let reader = ErasureReader::new(rtdb_unit_store::memory::writer(), "test".into(), db, None);
            let first = vec![2, 4, 8];
            let allocation = first.as_ptr().addr();
            let (cached, start) = reader.ledger_before(db, None, None, None, first).await?;
            assert_eq!((cached.positions.as_ptr().addr(), start), (allocation, 0));
            let cached = Arc::new(cached);
            for listing in [vec![2, 4, 8, 11], vec![1, 4, 8, 11], vec![2, 8, 11], vec![2, 4, 7, 8, 11]] {
                let allocation = listing.as_ptr().addr();
                let same_length = listing.len() == 4;
                let (next, start) = reader.ledger_before(db, None, None, Some(&cached), listing).await?;
                assert_eq!(start, 3);
                assert_eq!(next.positions, [2, 4, 8, 11]);
                if same_length { assert_eq!(next.positions.as_ptr().addr(), allocation); }
            }
            assert_eq!(cached.positions, [2, 4, 8]);
            let mut trimmed = Vec::with_capacity(4096);
            trimmed.push(9);
            let (next, start) = reader.ledger_before(db, Some(8), None, None, trimmed).await?;
            assert_eq!(start, 0);
            assert_eq!(next.positions, [9]);
            assert!(next.positions.capacity() < 4096);
            Ok(())
        })
    }

    #[test]
    fn a_refresh_excludes_ledgers_that_skipped_rows_needed_by_the_present_root() {
        let (own, parent) = (Uuid::from_u128(77), Uuid::from_u128(78));
        let ledger = |left| Arc::new(CapturedLedger {
            positions: vec![5], retired: None, masks: LineageErasures::default(), left, relied: None, runs: None,
        });
        let both = Arc::new(BTreeMap::from([(own, ledger(None)), (parent, ledger(Some(5)))]));
        let mut cache = LedgerCache { ledgers: Arc::clone(&both), ..LedgerCache::default() };
        let (_, captured) = cache.begin(own);
        assert!(captured.contains_key(&own) && !captured.contains_key(&parent));
        assert!(Arc::ptr_eq(&cache.ledgers, &both) && both.contains_key(&parent));
    }

    #[test]
    fn a_ledger_never_falls_back_to_a_shorter_one_under_a_higher_frontier() {
        let own = Uuid::from_u128(68);
        let ledger = |positions: &[u64], retired| BTreeMap::from([(own, Arc::new(CapturedLedger {
            positions: positions.to_vec(), retired, masks: LineageErasures::default(), left: None, relied: None, runs: None,
        }))]);
        for longer_first in [true, false] {
            let mut cache = LedgerCache::default();
            let ((one, _), (two, _)) = (cache.begin(own), cache.begin(own));
            let (longer, shorter) = (ledger(&[7, 9], Some(5)), ledger(&[], Some(7)));
            let (first, second) = if longer_first { (longer, shorter) } else { (shorter, longer) };
            cache.settle(own, one, first);
            cache.settle(own, two, second);
            assert_eq!(cache.current.unwrap().mark().newest(*own.as_bytes()), Some(9));
        }
    }

    /// A read needs every mask. So a node without room for the ledgers serves them uncharged, and charges them once it has.
    #[test]
    fn the_ledgers_a_reader_keeps_are_charged_to_the_node_and_never_refused() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let (parent, child) = (Uuid::from_u128(64), Uuid::from_u128(65));
            let docs = TableRef::new("public", "docs");
            // A row's mask, its boundary and the entry.
            let erase = 3 * SUBJECT_BYTES as usize;
            let memory = MemoryBudget::new(2 * erase);
            let reader = ErasureReader::new(Arc::clone(&store), "test".into(), child, Some(marks.clone())).charged_to(Arc::clone(&memory));
            for (position, charged) in [(1, erase), (2, 2 * erase), (3, 2 * erase)] {
                write(store.as_ref(), "test", parent, position, Timestamp(10), Timestamp(20), &[(docs.clone(), Iid([position as u8; 16]), 0)],
                    &[], &[], &[], &[parent, child], EraseInflight::default()).await.unwrap();
                marks.advance(store.as_ref(), parent, position).await.unwrap();
                let masks = reader.refresh(line(&[child, parent]), AncestorMarks::Fresh).await.unwrap();
                assert!((1..=position).all(|row| masks.erases(&docs, Iid([row as u8; 16]), Timestamp(5), 0, 0)));
                assert_eq!(memory.used_bytes(), charged);
                assert_eq!(reader.is_charged(), position <= 2);
            }
            drop(reader);
            assert_eq!(memory.used_bytes(), 0);
        })
    }

    #[test]
    fn exact_mirror_masking_observes_an_ancestor_commit_during_a_mark_lease() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), clock);
            let (root, fork) = (Uuid::from_u128(20), Uuid::from_u128(21));
            let ledger = EraseLedger::new(Arc::clone(&store), (*store).clone(), "test".into(), fork, Some(marks.clone()));
            let captured = LedgerMark(vec![(root.into_bytes(), None), (fork.into_bytes(), None)]);
            let masking = ledger.exact_masking(Arc::new(captured));
            assert_eq!(marks.leased(root).await.unwrap().erase, None);
            assert!(masking.ledgers_unchanged().await.unwrap());

            write(store.as_ref(), "test", root, 3, Timestamp(10), Timestamp(20), &[], &[], &[[1; 32]], &[], &[root, fork], EraseInflight::default())
                .await.unwrap();
            assert!(masking.ledgers_unchanged().await.unwrap());
            marks.advance(&store, root, 3).await.unwrap();

            assert_eq!(marks.leased(root).await.unwrap().erase, None);
            assert!(!masking.ledgers_unchanged().await.unwrap());
        })
    }

    #[test]
    fn ledger_position_cuts_preserve_repeated_names_and_extreme_bounds() {
        let positions = [0, 0, 2, 4, 4, 4, u64::MAX];
        assert_eq!(keep_above(positions.to_vec(), None), positions);
        for at in [0, 1, 2, 4, 5, u64::MAX] {
            assert_eq!(entries_beside(&positions, at), positions.iter().filter(|&&other| other != at).count());
            let expected: Vec<_> = positions.iter().copied().filter(|&other| other > at).collect();
            assert_eq!(keep_above(positions.to_vec(), Some(at)), expected);
        }
        assert_eq!(entries_beside(&[], 1), 0);
    }

    #[test]
    fn both_ledger_endpoints_require_a_complete_mark_and_respect_their_read_bounds() -> Result<()> {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let issuer = Uuid::from_u128(134);
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(),
                Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let mark = MaskingMark { erase: Some(9), entries: 2 };
            for (own, newest) in [(false, 9), (true, 11)] {
                assert_eq!(marked_newest(&store, &marks, issuer, mark, own, None, vec![4, 9, 11]).await?, Some(newest));
                let gap = marked_newest(&store, &marks, issuer, mark, own, None, vec![9, 11]).await.unwrap_err();
                assert_eq!(gap.code, crate::errors::ERASE_LEDGER);
            }
            enter_units(&store, "test", issuer, 9, 1, &[[1; 32]]).await?;
            let due = marks.read_listed_erases(&store, issuer, 4, 9, vec![1, 4, 9, 11]).await?;
            assert_eq!(due.iter().map(|item| (item.at, item.owes)).collect::<Vec<_>>(), [(9, Some(95))]);
            let mut masks = LineageErasures::default();
            assert_eq!(read_chain_entries(&store, "test", issuer, true, Some(9), None, vec![9, 11], &mut masks).await?, Some(9));
            assert!(masks.closes_in_memory(&[1; 32]));
            Ok(())
        })
    }

    #[test]
    fn a_purge_selects_only_the_committed_prefix_and_retries_a_prepared_suffix() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), clock);
            let issuer = Uuid::from_u128(40);
            for position in [3, 5] {
                if position == 3 { assert_eq!(marks.open(&store, issuer, 3, None).await.unwrap(), Some(1)); }
                write(store.as_ref(), "test", issuer, position, Timestamp(10), Timestamp(20), &[], &[], &[[1; 32]], &[], &[issuer], EraseInflight::default())
                    .await.unwrap();
                if position == 3 { assert_eq!(marks.purge_positions(store.as_ref(), issuer).await.unwrap(), (Vec::new(), true)); }
            }
            marks.advance(&store, issuer, 3).await.unwrap();
            assert_eq!(marks.purge_positions(store.as_ref(), issuer).await.unwrap(), (vec![3], true));
            marks.advance(&store, issuer, 5).await.unwrap();
            assert_eq!(marks.purge_positions(store.as_ref(), issuer).await.unwrap(), (vec![3, 5], false));
            marks.advance(&store, issuer, 7).await.unwrap();
            assert!(marks.purge_positions(store.as_ref(), issuer).await.is_err());
        })
    }

    #[test]
    fn erase_status_entries_are_visible_only_through_the_live_mark() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), clock);
            let (issuer, member) = (Uuid::from_u128(42), Uuid::from_u128(43));
            for (database, position, resolves) in [(issuer, 3, Vec::new()), (member, 5, vec![(issuer.into_bytes(), 3)])] {
                write(store.as_ref(), "test", database, position, Timestamp(10), Timestamp(20), &[], &[], &[[1; 32]],
                    &resolves, &[issuer, member], EraseInflight::default()).await.unwrap();
                assert!(marks.committed_entry(store.as_ref(), database, position).await.unwrap().is_none());
                assert_eq!(marks.leased(database).await.unwrap().erase, None);
                marks.advance(&store, database, position).await.unwrap();
                let committed = marks.committed_entry(store.as_ref(), database, position).await.unwrap().unwrap();
                assert_eq!(committed.resolves, resolves);
                assert_eq!(committed.erase_by, Timestamp(20));
                assert!(marks.committed_entry(store.as_ref(), database, position - 1).await.unwrap().is_none());
            }
            marks.advance(&store, issuer, 7).await.unwrap();
            assert!(marks.committed_entry(store.as_ref(), issuer, 7).await.is_err());
            assert!(marks.committed_entry(store.as_ref(), issuer, 3).await.unwrap().is_some());
        })
    }

    /// The fork family's closure: a unit the root's erase by unit closed is closed for a fork taken before the erase, a
    /// fork taken after it and a restore-chain incarnation alike, each reading the root's ledger; an unrelated unit is
    /// closed for none.
    #[test]
    fn every_reader_of_the_roots_ledger_holds_its_closed_units_whenever_it_was_forked() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), clock);
            let (root, before, after, restored) = (Uuid::from_u128(70), Uuid::from_u128(71), Uuid::from_u128(72), Uuid::from_u128(73));
            let (gone, kept) = ([0xaa; 32], [0xbb; 32]);
            let early = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), before, Some(marks.clone()));
            assert!(!early.refresh(line(&[before, root]), AncestorMarks::Fresh).await.unwrap().closes_in_memory(&gone));

            write(store.as_ref(), "test", root, 4, Timestamp(40), Timestamp(80), &[], &[], &[gone], &[], &[root, before], EraseInflight::default())
                .await.unwrap();
            marks.advance(&store, root, 4).await.unwrap();

            let forked_before = early.refresh(line(&[before, root]), AncestorMarks::Fresh).await.unwrap();
            assert!(forked_before.closes_in_memory(&gone), "a fork taken before the erase learns the closure from the root's entry");
            assert!(!forked_before.closes_in_memory(&kept));
            let late = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), after, Some(marks.clone()));
            assert!(late.refresh(line(&[after, root]), AncestorMarks::Leased).await.unwrap().closes_in_memory(&gone));
            let incarnation = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), restored, Some(marks.clone()));
            let chain = incarnation.refresh(line(&[restored, root]), AncestorMarks::Fresh).await.unwrap();
            assert!(chain.closes_in_memory(&gone), "a restore-chain incarnation reads the lost id's ledger");
            assert!(!chain.closes_in_memory(&kept));
            let own = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), root, Some(marks.clone()));
            assert!(own.refresh(line(&[root]), AncestorMarks::Fresh).await.unwrap().closes_in_memory(&gone));
            let planned = mark(store.as_ref(), "test", Some(&marks), &[root]).await.unwrap();
            assert!(chain_erasures(store.as_ref(), "test", &[root], &planned).await.unwrap().closes_in_memory(&gone));
        })
    }

    /// The receipt of an erase ends no refusal of its unit and moves no cursor: a reader that held the ledger before and one
    /// that opens after it answer the same, in the issuer, in a fork cut before the erase and in a restored database.
    #[test]
    fn a_settled_erase_keeps_its_unit_closed_and_moves_no_read_fingerprint() {
        crate::run(async {
            use crate::purge_archive::tests::{entry, receipt};
            use crate::purge::{MemberDischarge, StoreSurface, destroyed_log_line};
            use rtdb_storage_encoding::coord::DatabaseId;

            let store = rtdb_unit_store::memory::writer();
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let marks = MaskingMarks::new(registers.clone(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let register = MaskingMarkRegisters::new(&registers);
            let (root, before, restored) = (Uuid::from_u128(119), Uuid::from_u128(120), Uuid::from_u128(121));
            let gone = [0xaa; 32];
            let erase = Entry { scope: vec![root.into_bytes(), before.into_bytes()], units: vec![gone], ..entry(root) };
            register.open_masking_mark("test", Db(root)).await.unwrap();
            let mut bytes = ENTRY.to_vec();
            ciborium::into_writer(&erase, &mut bytes).unwrap();
            put_unit(store.as_ref(), entry_key("test", root, 8).unwrap(), Bytes::from(bytes)).await.unwrap();
            register.advance_masking_mark("test", Db(root), 8, None, 1).await.unwrap();

            let chains = [vec![root], vec![before, root], vec![restored, root]];
            let reader = |own| ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), own, Some(marks.clone()));
            let mut open = Vec::new();
            for chain in &chains {
                let held = reader(chain[0]);
                let masks = held.refresh(line(chain), AncestorMarks::Fresh).await.unwrap();
                assert!(masks.closes_in_memory(&gone));
                open.push((held, masks.read_fingerprint()));
            }
            assert_eq!(marks.earliest_unsettled(store.as_ref(), root, Version(8)).await.unwrap(), Unsettled::Due(erase.erase_by));

            let mut settled = receipt(root, 8);
            let fork = DatabaseId::from_uuid(before);
            settled.evidence.databases.push(fork);
            settled.evidence.durable_settlement.as_mut().unwrap().members.insert(fork, MemberDischarge::RewrittenAt(8));
            let log = settled.evidence.surfaces.iter_mut().find(|line| line.surface == StoreSurface::Log).unwrap();
            *log = destroyed_log_line(settled.erased, [5; 32], [4; 32], &settled.evidence.databases, Timestamp(80));
            let archive = marks.purge_archive(store.as_ref());
            archive.prepare(root, 8, &erase, settled, 0).await.unwrap();
            archive.publish(root, 8, &erase).await.unwrap().unwrap();
            assert_eq!(marks.earliest_unsettled(store.as_ref(), root, Version(8)).await.unwrap(), Unsettled::Nothing);

            for (chain, (held, fingerprint)) in chains.iter().zip(&open) {
                for reader in [held, &reader(chain[0])] {
                    let masks = reader.refresh(line(chain), AncestorMarks::Fresh).await.unwrap();
                    assert!(masks.closes_in_memory(&gone), "{} takes the unit again", chain[0]);
                    assert_eq!(masks.read_fingerprint(), *fingerprint, "a cursor of {} would expire", chain[0]);
                }
            }
        })
    }

    /// A lost database wrote an entry and never raised its mark over it. Its successor's reads do not apply the entry, so a
    /// rewrite must not either: it would remove a row that every read had answered. The database's own ledger counts whole.
    #[test]
    fn an_ancestors_entry_past_its_mark_counts_for_no_rewrite() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), clock);
            let (lost, successor) = (Uuid::from_u128(90), Uuid::from_u128(91));
            let (acknowledged, unfinished) = ([0xaa; 32], [0xbb; 32]);
            let recorded = EraseInflight::recorded(Duration::from_secs(60 * 60)).unwrap();
            write(store.as_ref(), "test", lost, 4, Timestamp(40), Timestamp(90), &[], &[], &[acknowledged], &[], &[lost, successor], recorded)
                .await.unwrap();
            marks.advance(&store, lost, 4).await.unwrap();
            write(store.as_ref(), "test", lost, 6, Timestamp(60), Timestamp(90), &[], &[], &[unfinished], &[], &[lost, successor], recorded)
                .await.unwrap();

            let (domain, chain) = ("test", [successor, lost]);
            let reader = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, domain.into(), successor, Some(marks.clone()));
            let read = reader.refresh(line(&chain), AncestorMarks::Fresh).await.unwrap();
            assert!(read.closes_in_memory(&acknowledged) && !read.closes_in_memory(&unfinished));

            let planned = mark(store.as_ref(), domain, Some(&marks), &chain).await.unwrap();
            assert_eq!(&planned, reader.reading().unwrap().mark(), "a rewrite plans under what the reads apply");
            let rewritten = chain_erasures(store.as_ref(), domain, &chain, &planned).await.unwrap();
            assert!(rewritten.closes_in_memory(&acknowledged) && !rewritten.closes_in_memory(&unfinished));
            assert!(!overtaken(store.as_ref(), domain, Some(&marks), &chain, &planned).await.unwrap());

            assert_eq!(mark(store.as_ref(), domain, None, &chain).await.unwrap_err().code, crate::errors::MASKING_MARK_MISSING,
                "without marks nobody can tell the unfinished entry from an acknowledged one");
            assert_eq!(mark(store.as_ref(), domain, None, &[successor]).await.unwrap().newest(*successor.as_bytes()), None);
            let mut listed = planned.clone();
            for (db, newest) in &mut listed.0 { if *db == *lost.as_bytes() { *newest = Some(6); } }
            assert!(overtaken(store.as_ref(), domain, Some(&marks), &chain, &listed).await.unwrap(),
                "a job that applied the unfinished entry is refused");
            assert_eq!(mark(store.as_ref(), domain, Some(&marks), &[lost]).await.unwrap().newest(*lost.as_bytes()), Some(6));

            marks.advance(&store, lost, 6).await.unwrap();
            assert!(overtaken(store.as_ref(), domain, Some(&marks), &chain, &planned).await.unwrap(), "the raised mark overtakes the job");
            assert!(!overtaken(store.as_ref(), domain, Some(&marks), &chain, &listed).await.unwrap());

            let unmarked = Uuid::from_u128(92);
            write(store.as_ref(), "test", unmarked, 3, Timestamp(30), Timestamp(90), &[], &[], &[unfinished], &[], &[unmarked, successor], recorded)
                .await.unwrap();
            let error = mark(store.as_ref(), domain, Some(&marks), &[successor, unmarked]).await.unwrap_err();
            assert_eq!(error.code, crate::errors::MASKING_MARK_MISSING, "a rewrite does not read a lost mark as no erase");
        })
    }

    /// The order an erase acknowledgement follows: entry, then masking mark, then the acknowledgement. Before the mark
    /// is raised, a family member reading its marks afresh may still accept the unit, and the erase is not acknowledged:
    /// a crash there leaves the entry owed, and the restarted writer raises the mark before it acknowledges or opens
    /// writes. Once the mark is raised, every fresh read holds the closure.
    #[test]
    fn a_family_member_holds_the_closure_from_the_mark_raise_that_precedes_the_acknowledgement() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), clock);
            let (root, fork) = (Uuid::from_u128(80), Uuid::from_u128(81));
            let gone = [0xcc; 32];
            let member = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), fork, Some(marks.clone()));
            member.refresh(line(&[fork, root]), AncestorMarks::Fresh).await.unwrap();

            let recorded = EraseInflight::recorded(Duration::from_secs(60 * 60)).unwrap();
            let deadline = recorded.deadline(Timestamp(60));
            let captured = member.reading().unwrap().mark().clone();
            marks.open(store.as_ref(), root, 6, None).await.unwrap();
            write(store.as_ref(), "test", root, 6, Timestamp(60), Timestamp(90), &[], &[], &[gone], &[], &[root, fork], recorded)
                .await.unwrap();
            let unraised = member.refresh(line(&[fork, root]), AncestorMarks::Fresh).await.unwrap();
            assert!(!unraised.closes_in_memory(&gone), "the entry alone, its mark unraised, is not yet the family's closure");

            marks.advance(&store, root, 6).await.unwrap();
            let remasked = member.remasked(&captured, &unraised).await.unwrap().unwrap();
            let raised = member.refresh(line(&[fork, root]), AncestorMarks::Fresh).await.unwrap();
            assert!(raised.closes_in_memory(&gone), "once the mark is raised, ahead of the acknowledgement, the member refuses the unit");
            assert_eq!(unraised.earliest_unheld_deadline(&unraised).unwrap(), None);
            assert_eq!(raised.earliest_unheld_deadline(&unraised).unwrap(), Some(deadline));
            assert_eq!(remasked.earliest_unheld_deadline(&unraised).unwrap(), Some(deadline));
        })
    }

    #[test]
    fn inherited_subjects_hold_the_reflected_suffix_after_a_later_capture() -> Result<()> {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), clock);
            let (root, fork) = (Uuid::from_u128(83), Uuid::from_u128(84));
            let reader = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), fork, Some(marks.clone()));
            let table = TableRef::new("public", "docs");
            let iid = Iid([4; 16]);
            let exact = EraseMark { time: Timestamp(10), version: 0, ordinal: 3 };
            write(store.as_ref(), "test", root, 6, Timestamp(20), Timestamp(90), &[(table.clone(), iid, 5)],
                &[], &[], &[], &[root, fork], EraseInflight::DEFAULT).await?;
            write(store.as_ref(), "test", root, 8, Timestamp(30), Timestamp(90), &[],
                &[(table.clone(), iid, exact)], &[], &[], &[root, fork], EraseInflight::DEFAULT).await?;
            write(store.as_ref(), "test", root, 11, Timestamp(40), Timestamp(90), &[(table.clone(), iid, 8)],
                &[], &[], &[], &[root, fork], EraseInflight::DEFAULT).await?;

            marks.advance(&store, root, 8).await?;
            reader.refresh(line(&[fork, root]), AncestorMarks::Fresh).await?;
            assert!(reader.inherited_subjects(root, Some(6), 11).await.is_err());
            assert!(reader.inherited_subjects(root, Some(6), 7).await.is_err());

            marks.advance(&store, root, 11).await?;
            reader.refresh(line(&[fork, root]), AncestorMarks::Fresh).await?;
            let suffix = reader.inherited_subjects(root, Some(6), 8).await?;
            assert_eq!(suffix.len(), 1);
            assert_eq!(suffix[0].t_e, Timestamp(30));
            assert!(suffix[0].of(&table).is_none());
            assert_eq!(suffix[0].versions_of(&table), Some(&BTreeMap::from([(iid, BTreeSet::from([exact]))])));
            Ok(())
        })
    }

    #[test]
    fn an_ordered_inherited_mask_reopens_only_its_committed_suffix() -> Result<()> {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), clock);
            let (issuer, member) = (Uuid::from_u128(83), Uuid::from_u128(84));
            let reader = ErasureReader::new(Arc::clone(&store), "test".into(), member, Some(marks.clone()));
            for position in [4, 6, 8] {
                write(&store, "test", issuer, position, Timestamp(20), Timestamp(90), &[], &[],
                    &[[position as u8; 32]], &[], &[issuer, member], EraseInflight::DEFAULT).await?;
            }
            marks.advance(&store, issuer, 6).await?;
            let issuer_id = issuer.into_bytes();
            assert!(reader.open_inherited_masks(&[(issuer_id, Some(4), 8)]).await.is_err());
            assert!(reader.open_inherited_masks(&[(issuer_id, Some(4), 5)]).await.is_err());

            marks.advance(&store, issuer, 8).await?;
            let reopened = reader.open_inherited_masks(&[(issuer_id, Some(4), 6)]).await?;
            assert_eq!(reopened.ancestor_read_through_entry(issuer_id), Some(6));
            assert!(!reopened.closes_in_memory(&[4; 32]));
            assert!(reopened.closes_in_memory(&[6; 32]));
            assert!(!reopened.closes_in_memory(&[8; 32]));
            Ok(())
        })
    }

    #[test]
    fn family_mask_admission_stops_at_the_observed_mark_even_with_a_prepared_suffix() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), clock);
            let (root, fork) = (Uuid::from_u128(83), Uuid::from_u128(84));
            let (committed, prepared) = ([1; 32], [2; 32]);
            let member = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), fork, Some(marks.clone()));
            let before = member.refresh(line(&[fork, root]), AncestorMarks::Fresh).await.unwrap();
            let held = member.reading().unwrap().mark().clone();
            for (position, digest) in [(6, committed), (9, prepared)] {
                write(store.as_ref(), "test", root, position, Timestamp(10), Timestamp(90), &[], &[], &[digest], &[], &[root, fork], EraseInflight::default())
                    .await.unwrap();
            }
            marks.advance(&store, root, 6).await.unwrap();

            for masks in [member.refresh(line(&[fork, root]), AncestorMarks::Fresh).await.unwrap(),
                member.remasked(&held, &before).await.unwrap().unwrap()] {
                assert!(masks.closes_in_memory(&committed));
                assert!(!masks.closes_in_memory(&prepared));
            }
            marks.advance(&store, root, 9).await.unwrap();
            let current = member.refresh(line(&[fork, root]), AncestorMarks::Fresh).await.unwrap();
            assert!(current.closes_in_memory(&prepared));
            marks.advance(&store, root, 10).await.unwrap();
            assert!(member.refresh(line(&[fork, root]), AncestorMarks::Fresh).await.is_err());
        })
    }

    /// A ledger that retired its only entry lists none, and its frontier still says that it had one. So its readers refuse
    /// without the mark, and nobody takes it for the ledger of a database that never erased.
    #[test]
    fn a_retired_ledger_without_its_mark_never_reads_as_one_that_never_erased() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let (never, retired) = (Uuid::from_u128(87), Uuid::from_u128(88));
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            crate::retirement::tests::plant(store.as_ref(), "test", retired, None, retirement::Retirement { through: 6, floor: 7, digest: [1; 32], entries: 1 }).await;

            assert!(marks.lost(store.as_ref(), never, false).await.unwrap().is_none(), "nobody knows of an erase");
            let silent = marks.lost(store.as_ref(), never, true).await.unwrap().expect("the head names an erase");
            assert!(silent.reads_as_never_erased());
            for told in [false, true] {
                let lost = marks.lost(store.as_ref(), retired, told).await.unwrap().expect("the frontier shows an erase");
                assert_eq!((lost.reads_as_never_erased(), lost.newest_entry(), lost.retired()), (false, None, Some(6)));
            }
            let reader = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), Uuid::from_u128(89), Some(marks));
            let refused = reader.refresh(line(&[Uuid::from_u128(89), retired]), AncestorMarks::Fresh).await.unwrap_err();
            assert_eq!(refused.code, crate::errors::MASKING_MARK_MISSING);
        })
    }

    /// Unrun. A mark was lost and opened again at no position, over a ledger that had entries.
    #[test]
    fn a_mark_that_was_opened_again_is_refused_by_what_is_left_of_its_ledger() {
        crate::run(async {
            use crate::masking_mark::MarkStanding;
            use crate::settled::{NoOlderUploads, ReadRoots, Review, Step, raise};

            let store = rtdb_unit_store::memory::writer();
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let register = MaskingMarkRegisters::new(&marks.registers);
            let settle = async |issuer| {
                for (position, number) in [(30, 1), (35, 2)] {
                    let review = [Step::Receipt, Step::Sources, Step::Images, Step::Family].into_iter()
                        .fold(Review::of(position, number), |review, step| review.passed(step, true).unwrap());
                    let family = vec![ReadRoots::of(issuer, Vec::new(), NoOlderUploads::of(false, &[], false).unwrap())];
                    assert!(raise(store.as_ref(), store.as_ref(), "test", issuer, review, family).await.unwrap().is_some());
                }
            };
            let refresh = async |issuer: Uuid| {
                let reader = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), issuer, Some(marks.clone()));
                reader.leave_settled(&[issuer], Some(Root { at: 50, digest: [0; 32] }), std::future::ready(Ok(false))).await;
                reader.refresh(line(&[issuer]), AncestorMarks::Fresh).await.map(drop)
            };
            // A first entry whose writer stopped before the mark, and the same with a number that only a later entry carries.
            let [first, later, empty, again] = [91, 92, 93, 94].map(Uuid::from_u128);
            for issuer in [first, later, empty, again] { register.open_masking_mark("test", Db(issuer)).await.unwrap(); }
            for (issuer, number) in [(first, 1), (later, 7)] { enter_units(store.as_ref(), "test", issuer, 40, number, &[[4; 32]]).await.unwrap(); }
            assert!(refresh(first).await.is_ok() && refresh(empty).await.is_ok());
            assert_eq!(refresh(later).await.unwrap_err().code, crate::errors::MASKING_MARK_MISSING);
            assert!(marks.lost(store.as_ref(), later, false).await.unwrap().is_some() && marks.lost(store.as_ref(), first, false).await.unwrap().is_none());
            // An ended database whose mark was lost is not closed at no position, which would hide the loss from its descendants.
            let ended = crate::masking_mark::ended;
            assert!(matches!(marks.standing(store.as_ref(), ended(later)).await.unwrap(), MarkStanding::Lost));
            assert_eq!(marks.close(store.as_ref(), ended(later)).await.unwrap_err().code, crate::errors::MASKING_MARK_MISSING);
            assert!(marks.closed(later).await.unwrap().is_none());
            for issuer in [first, empty] {
                assert!(matches!(marks.standing(store.as_ref(), ended(issuer)).await.unwrap(), MarkStanding::Open(mark) if mark.erase.is_none()));
            }
            for issuer in [first, empty] {
                settle(issuer).await;
                assert_eq!(refresh(issuer).await.unwrap_err().code, crate::errors::MASKING_MARK_MISSING, "a settled marker counts two entries");
            }
            // The next erase was entered over the new mark, which counts it as the first.
            enter_units(store.as_ref(), "test", again, 40, 1, &[[4; 32]]).await.unwrap();
            register.advance_masking_mark("test", Db(again), 40, None, 1).await.unwrap();
            assert!(refresh(again).await.is_ok());
            settle(again).await;
            assert_eq!(refresh(again).await.unwrap_err().code, crate::errors::MASKING_MARK_MISSING);
        })
    }

    /// Unrun. The mark was lost and opened again, and the entry that would show it cannot be read. Its reader is refused, and a
    /// read that comes later finds the loss.
    #[test]
    fn a_lost_mark_is_not_taken_for_a_first_entry_while_the_entry_cannot_be_read() {
        crate::run(async {
            use rtdb_unit_contract::error::Error;

            let memory = rtdb_unit_store::memory::MemoryUnits::new();
            let probe = rtdb_blob::probe::Probe::new();
            let store = memory.reader(|leaf| probe.decorate(leaf));
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let issuer = Uuid::from_u128(95);
            MaskingMarkRegisters::new(&marks.registers).open_masking_mark("test", Db(issuer)).await.unwrap();
            enter_units(memory.writer(), "test", issuer, 40, 7, &[[4; 32]]).await.unwrap();
            let entry = entry_key("test", issuer, 40).unwrap().to_string();
            for (error, code) in [
                (Error::Task("stopped".into()), rtdb_unit_contract::error::TASK),
                (Error::PermissionDenied { key: entry.clone(), message: "denied".into() }, rtdb_unit_contract::error::PERMISSION_DENIED),
                (Error::KeyHomeDamaged { key: entry.clone(), reason: "test".into() }, rtdb_unit_contract::error::KEY_HOME_DAMAGED),
                (Error::CorruptUnit { key: entry.clone(), reason: "test".into() }, rtdb_unit_contract::error::CORRUPT_UNIT),
            ] {
                probe.fail_next_read(&entry, error);
                let refused = marks.had_a_mark(&store, issuer, &[40]).await.unwrap_err();
                assert_eq!(refused.code, code);
                probe.fail_next_read(&entry, match code {
                    rtdb_unit_contract::error::CORRUPT_UNIT => Error::CorruptUnit { key: entry.clone(), reason: "test".into() },
                    _ => Error::Task("stopped".into()),
                });
                assert!(unread_entry(&store, "test", &marks, issuer).await.unwrap().is_some(), "no writer opens over it, for now or for good");
                assert!(refused.message.is_some_and(|text| text.contains("A first entry that cannot be read") && text.contains(&issuer.to_string())));
                for closes in [false, true] {
                    probe.fail_next_read(&entry, Error::Task("stopped".into()));
                    let ended = crate::masking_mark::ended(issuer);
                    let refused = if closes { marks.close(&store, ended).await.map(drop) } else { marks.standing(&store, ended).await.map(drop) };
                    assert_eq!(refused.unwrap_err().code, rtdb_unit_contract::error::TASK);
                }
                assert!(marks.closed(issuer).await.unwrap().is_none());
            }
            assert!(marks.had_a_mark(&store, issuer, &[40]).await.unwrap());
            assert!(!marks.had_a_mark(&store, issuer, &[41]).await.unwrap(), "an entry that is gone shows nothing");
            assert!(unread_entry(&store, "test", &marks, issuer).await.unwrap().is_none(), "the entry opens again");
            probe.fail_next_read(&entry, Error::CorruptUnit { key: entry.clone(), reason: "test".into() });
            let short = active_erases(&store, "test", Some(&marks), issuer).await.unwrap().short.expect("a deletion holds, and is told why");
            assert_eq!(short.code, rtdb_unit_contract::error::CORRUPT_UNIT);
        })
    }

    /// Entries with no mark are a lost mark, for the database itself and for its forks. The first entry follows an open mark,
    /// so a new database, a fork before the first erase and a writer stopped before its first mark all read.
    #[test]
    fn a_ledger_with_entries_and_no_mark_is_refused_and_every_first_entry_has_one() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let (root, fork) = (Uuid::from_u128(85), Uuid::from_u128(86));
            let gone = [0xce; 32];
            let marked = || MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let reader = |own, marks: &MaskingMarks| ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), own, Some(marks.clone()));

            let marks = marked();
            let (own, member) = (reader(root, &marks), reader(fork, &marks));
            own.refresh(line(&[root]), AncestorMarks::Fresh).await.unwrap();
            member.refresh(line(&[fork, root]), AncestorMarks::Leased).await.unwrap();
            let ledger = EraseLedger::new(Arc::clone(&store) as Arc<UnitStore>, store.as_ref().clone(), "test".into(), root, Some(marks.clone()));
            ledger.write(store.as_ref(), OwedEntry {
                after: None, erase_ordinals: Default::default(), position: 6, t_e: Timestamp(60), erase_by: Timestamp(90), erased: &[], versions: &[], places: &BTreeSet::new(),
                units: &[gone], resolves: &[], rows_owed: false, part_of: None, scope: vec![root, fork], inflight: EraseInflight::DEFAULT,
            }).await.unwrap();
            for masks in [own.refresh(line(&[root]), AncestorMarks::Fresh).await.unwrap(),
                member.refresh(line(&[fork, root]), AncestorMarks::Leased).await.unwrap()] {
                assert!(!masks.closes_in_memory(&gone), "the writer stopped before the mark, so nobody was told");
            }

            let lost = marked();
            for (own, chain) in [(root, vec![root]), (fork, vec![fork, root])] {
                for ancestors in [AncestorMarks::Fresh, AncestorMarks::Leased] {
                    let refused = reader(own, &lost).refresh(line(&chain), ancestors).await.unwrap_err();
                    assert_eq!(refused.code, crate::errors::MASKING_MARK_MISSING);
                }
            }

            marks.advance(&store, root, 6).await.unwrap();
            assert!(own.refresh(line(&[root]), AncestorMarks::Fresh).await.unwrap().closes_in_memory(&gone));
            MaskingMarkRegisters::new(&marks.registers).lose("test", Db(root)).await.unwrap();
            assert_eq!(own.refresh(line(&[root]), AncestorMarks::Fresh).await.unwrap_err().code, crate::errors::MASKING_MARK_MISSING);
            assert_eq!(own.confirmed_masks(&[root]).await.unwrap_err().code, crate::errors::MASKING_MARK_MISSING);

            // A writer that opens the mark again at no position says that no erase was published. A reader that took one, and a
            // new one that lists a second entry, know better.
            MaskingMarkRegisters::new(&marks.registers).open_masking_mark("test", Db(root)).await.unwrap();
            assert_eq!(own.refresh(line(&[root]), AncestorMarks::Fresh).await.unwrap_err().code, crate::errors::MASKING_MARK_MISSING);
            assert_eq!(own.confirmed_masks(&[root]).await.unwrap_err().code, crate::errors::MASKING_MARK_MISSING);
            let refused = marks.open(store.as_ref(), root, 9, Some(6)).await.unwrap_err();
            assert_eq!(refused.code, crate::errors::MASKING_MARK_MISSING, "no second entry follows a mark at no position");
            write(store.as_ref(), "test", root, 9, Timestamp(90), Timestamp(99), &[], &[], &[[0xcf; 32]], &[], &[root, fork], EraseInflight::DEFAULT)
                .await.unwrap();
            let refused = reader(fork, &marks).refresh(line(&[fork, root]), AncestorMarks::Leased).await.unwrap_err();
            assert_eq!(refused.code, crate::errors::MASKING_MARK_MISSING);

            let lost = marks.lost(store.as_ref(), root, false).await.unwrap().expect("two entries and no erase told");
            let told = crate::masking_mark::decision::told_before(rtdb_storage_encoding::coord::DatabaseId(root.into_bytes()), 0, Some(6));
            let proved = lost.proved(told, Some(9), &[6]).unwrap();
            assert!(marks.restore(&lost, proved).await.is_err(), "the lost mark may have reached the erase at 9");
            assert!(marks.restore(&lost, proved.finished(9).unwrap()).await.unwrap());
            assert!(!marks.restore(&lost, proved.finished(9).unwrap()).await.unwrap(), "the register changed since");
            assert!(marks.lost(store.as_ref(), root, true).await.unwrap().is_none());
            assert!(reader(fork, &marks).refresh(line(&[fork, root]), AncestorMarks::Leased).await.unwrap().closes_in_memory(&gone));
        })
    }

    /// The entry at the mark is listed, and an older one is not. A reader that asked only for the newest took the ledger as
    /// whole, and the rows of the erase at 5 came back. Nobody opens an entry to find that out.
    #[test]
    fn a_ledger_that_lacks_any_marked_entry_is_refused_by_every_reader() {
        crate::run(async {
            let (raw, store) = sealed_store().await;
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let (root, fork) = (Uuid::from_u128(95), Uuid::from_u128(96));
            let reader = |own| ErasureReader::new(Arc::clone(&store), "test".into(), own, Some(marks.clone()));
            let (keys, sealing) = sealing_handle(&store, root).await;
            let empty = reader(fork).refresh(line(&[fork, root]), AncestorMarks::Fresh).await.unwrap();
            let held = reader(fork);
            held.refresh(line(&[fork, root]), AncestorMarks::Fresh).await.unwrap();
            let before = held.reading().unwrap().mark().clone();
            for position in [3, 5, 7] {
                write(&sealing, "test", root, position, Timestamp(10), Timestamp(20), &[], &[], &[[position as u8; 32]], &[], &[root, fork], EraseInflight::DEFAULT)
                    .await.unwrap();
            }
            keys.publish().await.unwrap();
            marks.advance(&store, root, 7).await.unwrap();
            assert_eq!(marks.read(root).await.unwrap(), MaskingMark { erase: Some(7), entries: 3 });
            let planned = mark(&store, "test", Some(&marks), &[fork, root]).await.unwrap();
            let docs = TableRef::new("public", "docs");
            assert_eq!(naming_table(&store, "test", root, &docs, 0, 7).await.unwrap(), Some(vec![]), "these erases name no table");
            assert_eq!(naming_table(&store, "test", root, &docs, 0, 9).await.unwrap(), None, "no entry stands at 9 yet");
            assert!(active_erases(&store, "test", Some(&marks), root).await.unwrap().short.is_none());
            assert!(lost_entry(&store, "test", &marks, root).await.unwrap().is_none());
            assert!(reader(fork).refresh(line(&[fork, root]), AncestorMarks::Fresh).await.unwrap().closes_in_memory(&[5; 32]));

            raw.remove(&entry_key("test", root, 5).unwrap()).await;
            let refused = |error: Anomaly| assert_eq!(error.code, crate::errors::ERASE_LEDGER);
            for ancestors in [AncestorMarks::Fresh, AncestorMarks::Leased] {
                refused(reader(fork).refresh(line(&[fork, root]), ancestors).await.unwrap_err());
            }
            refused(reader(root).refresh(line(&[root]), AncestorMarks::Fresh).await.unwrap_err());
            refused(held.remasked(&before, &empty).await.unwrap_err());
            refused(held.open_inherited_masks(&[(root.into_bytes(), None, 7)]).await.unwrap_err());
            refused(marks.purge_positions(&store, root).await.unwrap_err());
            for chain in [&[fork, root][..], &[root]] {
                refused(mark(&store, "test", Some(&marks), chain).await.unwrap_err());
            }
            refused(chain_erasures(&store, "test", &[fork, root], &planned).await.unwrap_err());
            refused(naming_table(&store, "test", root, &docs, 0, 7).await.unwrap_err());
            refused(naming_table(&store, "test", root, &docs, 5, 7).await.unwrap_err());
            let active = active_erases(&store, "test", Some(&marks), root).await.unwrap();
            assert_eq!(active.listed.to_vec(), [3, 7]);
            refused(active.short.expect("the erase at 5 may be owed"));
            refused(lost_entry(&store, "test", &marks, root).await.unwrap().expect("no writer of this chain opens"));
            for unknown in [5, 6] {
                refused(marks.committed_entry(&store, root, unknown).await.unwrap_err());
            }
            assert!(marks.committed_entry(&store, root, 3).await.unwrap().is_some());
            assert!(lost_entry(&store, "test", &marks, fork).await.unwrap().is_none(), "the fork's own ledger is whole");
            let unmarked = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            assert!(lost_entry(&store, "test", &unmarked, root).await.unwrap().is_none(), "a lost mark is the opening writer's to put back");
        })
    }

    /// Retired entries are no longer listed, and a member's resolution is an entry like any other. Neither makes a read
    /// refuse. An entry that goes missing beside them does.
    #[test]
    fn retired_and_resolving_entries_keep_the_ledger_readable() {
        crate::run(async {
            let (raw, store) = sealed_store().await;
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let (root, member, child) = (Uuid::from_u128(97), Uuid::from_u128(98), Uuid::from_u128(99));
            let (keys, sealing) = sealing_handle(&store, root).await;
            for (position, resolves) in [(3, &[][..]), (5, &[(root.into_bytes(), 2)][..]), (7, &[][..])] {
                write(&sealing, "test", member, position, Timestamp(10), Timestamp(20), &[], &[], &[[position as u8; 32]], resolves, &[member, child], EraseInflight::DEFAULT)
                    .await.unwrap();
            }
            keys.publish().await.unwrap();
            marks.advance(&store, member, 7).await.unwrap();
            let read = async || {
                let reader = ErasureReader::new(Arc::clone(&store), "test".into(), child, Some(marks.clone()));
                reader.refresh(line(&[child, member]), AncestorMarks::Fresh).await
            };
            assert!(read().await.unwrap().closes_in_memory(&[5; 32]));

            let retired = |through, entries| retirement::Retirement { through, floor: through + 1, digest: [1; 32], entries };
            retirement::tests::plant(&store, "test", member, None, retired(3, 1)).await;
            assert!(read().await.unwrap().closes_in_memory(&[5; 32]), "its object may still be stored");
            raw.remove(&entry_key("test", member, 3).unwrap()).await;
            assert!(read().await.unwrap().closes_in_memory(&[7; 32]), "and it may be gone");
            assert!(lost_entry(&store, "test", &marks, member).await.unwrap().is_none(), "a retired entry is not lost");
            raw.remove(&entry_key("test", member, 5).unwrap()).await;
            assert_eq!(read().await.unwrap_err().code, crate::errors::ERASE_LEDGER);
            retirement::tests::plant(&store, "test", member, Some(retired(3, 1)), retired(5, 2)).await;
            assert!(read().await.unwrap().closes_in_memory(&[7; 32]));
        })
    }

    /// Unrun. The entry at 3 is retired. Its unit is in a run, whose marker is away at first.
    #[test]
    fn a_unit_of_a_retired_entry_is_asked_of_the_runs_and_never_called_open() {
        crate::run(async {
            let (raw, store) = sealed_store().await;
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let issuer = Uuid::from_u128(121);
            let (keys, sealing) = sealing_handle(&store, issuer).await;
            for position in [3, 5] {
                write(&sealing, "test", issuer, position, Timestamp(10), Timestamp(20), &[], &[], &[[position as u8; 32]], &[], &[issuer], EraseInflight::DEFAULT)
                    .await.unwrap();
            }
            keys.publish().await.unwrap();
            marks.advance(&store, issuer, 5).await.unwrap();
            crate::closed_units::close(&store, &keys, &sealing, "test", issuer, Settled { through: 3, entries: 1 }, true).await.unwrap();
            let named = crate::closed_units::markers("test", issuer).unwrap();
            let standing = store.list(Some(named.key())).await.unwrap();
            let [marker] = &standing[..] else { panic!("one run stands") };
            raw.remove(&marker.key).await;
            let retired = retirement::Retirement { through: 3, floor: 4, digest: [1; 32], entries: 1 };
            retirement::tests::plant(&store, "test", issuer, None, retired).await;
            raw.remove(&entry_key("test", issuer, 3).unwrap()).await;

            let reader = ErasureReader::new(Arc::clone(&store), "test".into(), issuer, Some(marks));
            let masks = reader.refresh(line(&[issuer]), AncestorMarks::Fresh).await.unwrap();
            assert_eq!([3, 5, 9].map(|unit| masks.closes(&[unit; 32])), [Closes::Ask, Closes::Closed, Closes::Ask], "no run is open");
            for unit in [3, 9] { assert_eq!(closes_one(&masks, None, [[unit; 32]]).unwrap_err().code, rtdb_domain::errors::ERASES_NOT_KNOWN); }
            assert!(closes_one(&masks, None, [[9; 32], [5; 32]]).unwrap(), "one that is closed for certain is enough");
            assert!(reader.confirmed_masks(&[issuer]).await.unwrap().is_none(), "the runs are tried again");

            let before = Arc::clone(&reader.cache.lock().unwrap().ledgers);
            put_once(&sealing, &marker.key).await.unwrap();
            keys.publish().await.unwrap();
            let mark = reader.marks.as_ref().unwrap().read(issuer).await.unwrap();
            let fresh = reader.refresh_ledger(&issuer, Some(mark), None).await.unwrap();
            assert!(fresh.lacks_runs());
            let allocation = Arc::as_ptr(&fresh).addr();
            let mut judged = BTreeMap::from([(issuer, fresh)]);
            reader.install_runs(&mut judged, &before).await;
            assert_eq!(Arc::as_ptr(&judged[&issuer]).addr(), allocation);
            assert!(judged[&issuer].runs.is_some());

            let masks = reader.refresh(line(&[issuer]), AncestorMarks::Fresh).await.unwrap();
            let after = Arc::clone(&reader.cache.lock().unwrap().ledgers);
            assert!(before[&issuer].lacks_runs() && after[&issuer].runs.is_some());
            assert!(!Arc::ptr_eq(&before[&issuer], &after[&issuer]));
            assert_eq!(masks.closes(&[3; 32]), Closes::Ask, "the filter admits it, and only the page knows");
            assert!(!masks.closes_in_memory(&[3; 32]));
            let refused = closes_one(&masks, None, [[3; 32]]).unwrap_err();
            assert_eq!(refused.code, rtdb_domain::errors::ERASES_NOT_KNOWN, "the page is fetched beside the turn");
            let closed = loop {
                rtdb_effects::yield_now().await;
                if let Ok(closed) = closes_one(&masks, None, [[3; 32]]) { break closed; }
            };
            assert!(closed && closes_one(&masks, None, [[5; 32]]).unwrap());
            assert!(reader.confirmed_masks(&[issuer]).await.unwrap().is_some());
        })
    }

    /// The mark went, and an entry with it. The rest accounts for no whole ledger, so a mark put back would say that it does.
    #[test]
    fn a_lost_mark_does_not_go_back_over_a_ledger_that_lost_an_entry_too() {
        crate::run(async {
            for missing in [None, Some(3), Some(5)] {
                let (raw, store) = sealed_store().await;
                let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
                let root = Uuid::from_u128(100);
                let (keys, sealing) = sealing_handle(&store, root).await;
                for position in [3, 5, 7] {
                    write(&sealing, "test", root, position, Timestamp(10), Timestamp(20), &[], &[], &[], &[], &[root], EraseInflight::DEFAULT)
                        .await.unwrap();
                }
                keys.publish().await.unwrap();
                marks.advance(&store, root, 7).await.unwrap();
                MaskingMarkRegisters::new(&marks.registers).lose("test", Db(root)).await.unwrap();
                if let Some(missing) = missing { raw.remove(&entry_key("test", root, missing).unwrap()).await; }

                let lost = marks.lost(&store, root, false).await.unwrap().unwrap();
                let told = crate::masking_mark::decision::told_before(rtdb_storage_encoding::coord::DatabaseId(root.into_bytes()), 8, None);
                let proved = lost.proved(told, None, &[]);
                assert_eq!(proved.is_some(), missing.is_none());
                if let Some(proved) = proved {
                    assert!(marks.restore(&lost, proved).await.unwrap());
                    assert_eq!(marks.read(root).await.unwrap(), MaskingMark { erase: Some(7), entries: 3 });
                }
            }
        })
    }

    #[test]
    fn no_erase_is_entered_or_purged_without_masking_marks() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let root = Uuid::from_u128(101);
            let ledger = |marks| EraseLedger::new(Arc::clone(&store), store.as_ref().clone(), "test".into(), root, marks);
            let places = BTreeSet::new();
            let owed = || OwedEntry {
                after: None, erase_ordinals: Default::default(), position: 6, t_e: Timestamp(60), erase_by: Timestamp(90), erased: &[], versions: &[],
                places: &places, units: &[[1; 32]], resolves: &[], rows_owed: false, part_of: None, scope: vec![root], inflight: EraseInflight::DEFAULT,
            };
            let reader = ErasureReader::new(Arc::clone(&store), "test".into(), root, None);
            reader.refresh(line(&[root]), AncestorMarks::Fresh).await.unwrap();
            assert!(unmarked_positions(&store, "test", root).await.unwrap().is_empty());
            assert_eq!(ledger(None).write(&store, owed()).await.unwrap_err().code, crate::errors::MASKING_MARK_MISSING);
            assert!(listed(&store, "test", root).await.unwrap().is_empty());

            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            ledger(Some(marks)).write(&store, owed()).await.unwrap();
            assert_eq!(reader.refresh(line(&[root]), AncestorMarks::Fresh).await.unwrap_err().code, crate::errors::MASKING_MARK_MISSING);
            assert_eq!(unmarked_positions(&store, "test", root).await.unwrap_err().code, crate::errors::MASKING_MARK_MISSING);
        })
    }

    /// R5c: every other member of the family owes the root's erase by unit a resolution of its own history until its own
    /// ledger holds an entry naming that erase; the root owes none, and a member's resolution is no resolution for its
    /// own forks, which read it as an ancestor's ledger.
    #[test]
    fn a_member_owes_the_roots_erase_by_unit_a_resolution_until_its_own_ledger_names_it() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), clock);
            let (root, member, grandchild) = (Uuid::from_u128(90), Uuid::from_u128(91), Uuid::from_u128(92));
            let gone = [0xdd; 32];
            write(store.as_ref(), "test", root, 3, Timestamp(30), Timestamp(60), &[], &[], &[gone], &[], &[root, member], EraseInflight::default())
                .await.unwrap();
            marks.advance(&store, root, 3).await.unwrap();

            let issuer = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), root, Some(marks.clone()));
            assert!(issuer.refresh(line(&[root]), AncestorMarks::Fresh).await.unwrap().unresolved().is_empty(), "the issuer owes no resolution");
            let reader = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), member, Some(marks.clone()));
            let owed = reader.refresh(line(&[member, root]), AncestorMarks::Fresh).await.unwrap().unresolved();
            assert_eq!(owed, vec![rtdb_fold_core::erasure::FamilyErase { issuer: *root.as_bytes(), position: 3, units: BTreeSet::from([gone]) }]);
            assert_eq!(resolution(store.as_ref(), "test", member, root, 3).await.unwrap(), Resolution::default());

            let version = EraseMark { time: Timestamp(20), version: 0, ordinal: 1 };
            let docs = TableRef::new("public", "docs");
            marks.open(store.as_ref(), member, 7, None).await.unwrap();
            write(store.as_ref(), "test", member, 7, Timestamp(70), Timestamp(99), &[], &[(docs.clone(), Iid([5; 16]), version)], &[gone],
                &[(*root.as_bytes(), 3)], &[member, grandchild], EraseInflight::default()).await.unwrap();
            let prepared = reader.refresh(line(&[member, root]), AncestorMarks::Fresh).await.unwrap();
            assert_eq!(prepared.first_resolution(root.into_bytes(), 3), None);
            marks.advance(&store, member, 7).await.unwrap();
            let resolved = reader.refresh(line(&[member, root]), AncestorMarks::Fresh).await.unwrap();
            assert!(resolved.unresolved().is_empty(), "the member's own entry resolves the erase");
            assert_eq!(resolved.first_resolution(root.into_bytes(), 3), Some(Version(7)));
            assert_eq!(resolved.slot(&docs, Iid([5; 16]), version.time, version.version, version.ordinal), Some(rtdb_fold_core::erasure::Slot::Tombstone),
                "the member's own version carrying the unit reads as a tombstone");
            assert_eq!(resolution(store.as_ref(), "test", member, root, 3).await.unwrap().last, Some(7));

            let below = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), grandchild, Some(marks.clone()));
            let inherited = below.refresh(line(&[grandchild, member, root]), AncestorMarks::Fresh).await.unwrap();
            assert_eq!(inherited.unresolved().len(), 1, "a member's resolution is no resolution of its fork's own history");
            assert!(inherited.erases(&docs, Iid([5; 16]), version.time, version.version, version.ordinal), "the fork reads its parent's version as erased");
        })
    }

    /// The issuer closes its units first. Its later entries name the rows, and only the last of them resolves the erase.
    #[test]
    fn an_erase_in_parts_hides_its_units_at_once_and_is_resolved_by_its_last_entry() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let (root, docs, gone) = (Uuid::from_u128(90), TableRef::new("public", "docs"), [0xdd; 32]);
            let erase = (*root.as_bytes(), 3);
            let reader = ErasureReader::new(Arc::clone(&store) as Arc<UnitStore>, "test".into(), root, Some(marks.clone()));
            let row = |iid: u8| (docs.clone(), Iid([iid; 16]), EraseMark { time: Timestamp(20), version: 0, ordinal: 1 });
            type Written<'a> = (u64, i64, &'a [(TableRef, Iid, EraseMark)], &'a [[u8; 32]], &'a [([u8; 16], u64)], bool, Option<([u8; 16], u64)>);
            let (first, second) = ([row(1)], [row(2)]);
            let entries: [Written<'_>; 3] = [
                (3, 60, &[], &[gone], &[], true, None),
                (4, 61, &first, &[], &[], false, Some(erase)),
                (5, 62, &second, &[gone], &[erase], false, None),
            ];
            for (number, (position, erase_by, versions, units, resolves, rows_owed, part_of)) in (1..).zip(entries) {
                write_entry(
                    store.as_ref(), "test", root, position, number, Timestamp(30), Timestamp(erase_by), &[], versions, &BTreeSet::new(), units, resolves,
                    &[root], EraseInflight::default(), BTreeSet::new(), BTreeSet::new(), rows_owed, part_of,
                ).await.unwrap();
                marks.advance(&store, root, position).await.unwrap();
                let masks = reader.refresh(line(&[root]), AncestorMarks::Fresh).await.unwrap();
                assert!(masks.closes_in_memory(&gone));
                assert_eq!(masks.has_unresolved(), position < 5, "the entry at {position}");
                let parts = masks.resolution_parts(erase.0, erase.1).unwrap();
                assert_eq!((parts.entries, parts.erase_by), (number.min(2), Timestamp(60)), "every part takes the deadline of the first");
                let named = resolution(store.as_ref(), "test", root, root, 3).await.unwrap();
                assert_eq!(named.last, (position == 5).then_some(5));
                assert_eq!(named.parts, if position == 3 { Vec::new() } else { vec![4] });
            }
            let named = resolution(store.as_ref(), "test", root, root, 3).await.unwrap();
            assert_eq!(named.entries().map(Iterator::collect::<Vec<_>>), Some(vec![4, 5]));
        })
    }

    /// Unrun. The fork erased rows in a native transaction, and then named a part of the rows of an erase of its parent. The entry
    /// that resolves that one is not written yet.
    #[test]
    fn an_image_names_an_erase_without_an_operation_and_one_that_is_resolved_in_part() {
        crate::run(async {
            use crate::carried::{ImageErases, Unmasked, WholeRows, open_erases};
            use rtdb_storage_encoding::coord::Version;

            let store = rtdb_unit_store::memory::writer();
            let marks = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let (fork, parent, docs) = (Uuid::from_u128(90), Uuid::from_u128(89), TableRef::new("public", "docs"));
            let row = |iid: u8| [(docs.clone(), Iid([iid; 16]), EraseMark { time: Timestamp(20), version: 0, ordinal: 1 })];
            for (number, (position, part_of)) in (1..).zip([(3, None), (4, Some((*parent.as_bytes(), 2)))]) {
                write_entry(
                    store.as_ref(), "test", fork, position, number, Timestamp(30), Timestamp(60), &[], &row(number as u8), &BTreeSet::new(), &[], &[],
                    &[fork], EraseInflight::default(), BTreeSet::new(), BTreeSet::new(), false, part_of,
                ).await.unwrap();
                marks.advance(&store, fork, position).await.unwrap();
            }
            let named = |through| open_erases(store.as_ref(), "test", Some(&marks), fork, Version(through), 1 << 20);
            let open = named(4).await.unwrap();
            assert_eq!(open.whole_rows, [WholeRows { position: 3, erase_by: Timestamp(60) }]);
            let erases = ImageErases::decode(&open.encoded).unwrap();
            assert_eq!(erases, ImageErases { own: Vec::new(), resolved: [(*fork.as_bytes(), 3), (*parent.as_bytes(), 2)].into() });
            assert_eq!(erases.answered(fork, &[]), Err(Unmasked { issuer: parent, position: 2 }));
            let below = ImageErases::decode(&named(3).await.unwrap().encoded).unwrap();
            assert_eq!(below.answered(fork, &[]), Err(Unmasked { issuer: fork, position: 3 }), "no closure holds an erase of whole rows");
        })
    }

    #[test]
    fn resolution_fences_the_ordered_scan_once_and_stops_at_the_first_match() {
        crate::run(async {
            let memory = rtdb_unit_store::memory::MemoryUnits::new();
            let probe = rtdb_blob::probe::Probe::new();
            let store = memory.reader(|leaf| probe.decorate(leaf));
            let (issuer, member) = (Uuid::from_u128(93), Uuid::from_u128(94));
            let erase = [(*issuer.as_bytes(), 3)];
            for (at, resolves) in [(1, &[][..]), (4, &erase[..]), (7, &erase[..])] {
                write(memory.writer(), "test", member, at, Timestamp(20), Timestamp(30), &[], &[], &[], resolves,
                    &[member], EraseInflight::default()).await.unwrap();
            }
            let head = ObjectKey::new(format!("{}/rtdb/domain/test/domain-mutable/rtdb-erase-ledger/erase-retirement-head/{}", rtdb_unit_contract::FamilySpace::Register.prefix(), member.simple())).unwrap();
            assert_eq!(resolution(&store, "test", member, issuer, 3).await.unwrap().last, Some(4));
            assert_eq!(probe.reads_under(&head), 2);
            for at in [1, 4] {
                assert!(probe.reads_under(&Raw::at(&entry_key("test", member, at).unwrap())) > 0);
            }
            assert_eq!(probe.reads_under(&Raw::at(&entry_key("test", member, 7).unwrap())), 0);
        })
    }
}
