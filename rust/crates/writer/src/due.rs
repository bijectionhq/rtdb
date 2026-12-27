//! What a database owes, derived from its committed state, and the port that its writer reports it through
//! (Pass C §3.3, T11a, T16, cross-pass X7-o/c/w/k/r/r', X12, and binding Amendment 7).
//!
//! The writer reports the whole [`DueSet`] of its database at a version-first [`ReportPosition`] through [`DueReporter::report`].
//! `rtdb_attachment::due` owns the vocabulary, and the control plane stores it.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_w33_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_w35_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registry_step;

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;

pub use rtdb_erase_ledger::settled::NamedDeadlines;

use rtdb_attachment::{
    due::{AfterErase, AppDue, DuePurpose, DueSet, HoldFenceClose, ReportPosition, ScopeJobDue},
    timer::DueTarget,
};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};
use uuid::Uuid;

/// Kept per binding Amendment 7 (overriding Pass C's deletion): one row deadline slot on the Store
/// clock in microseconds. Rewinds on in-place restore with a marker-derived `event_id`, stays
/// deferred (never dropped) while suspended, fires once after Resume, and fires only in the
/// destination after a pool move.
///
/// It names a row by its key, so it stays in memory. The control plane stores its
/// [`rtdb_attachment::timer::EventTimer`] instead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowDeadlineDue {
    pub table: TableRef,
    pub row_key: Vec<u8>,
    pub role: String,
    pub at_micros: i64,
    pub event_id: Uuid,
    /// Where the pool routes the deadline when it fires (SHARD-v2 R4): `Unsharded` at N = 1, and then absent.
    pub target: DueTarget,
}

impl From<&rtdb_row_deadlines::RowDeadlineTimer> for RowDeadlineDue {
    fn from(timer: &rtdb_row_deadlines::RowDeadlineTimer) -> Self {
        Self {
            table: timer.table.clone(),
            row_key: timer.row_key.clone(),
            role: timer.role.clone(),
            at_micros: timer.at_micros,
            event_id: timer.event_id,
            target: timer.target,
        }
    }
}

impl From<&RowDeadlineDue> for rtdb_row_deadlines::RowDeadlineTimer {
    fn from(due: &RowDeadlineDue) -> Self {
        Self {
            table: due.table.clone(),
            row_key: due.row_key.clone(),
            role: due.role.clone(),
            at_micros: due.at_micros,
            event_id: due.event_id,
            target: due.target,
        }
    }
}

/// Terminal disposition for [`derive`] (T11a).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndDisposition {
    /// Permanently dropped: yields only disposal.
    Dropped,
    /// Moved to another pool: yields the empty set in the pool left; destination derives all.
    Moved,
}

/// Database disposition input to pure [`derive`] (T11a).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    Serving,
    Parked,
    Ended(EndDisposition),
}

/// Pure committed-state snapshot consumed by [`derive`] with or without a seated writer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeriveInput {
    pub erase_due_micros: Option<i64>,
    pub has_open_erase: bool,
    pub collect_due_micros: Option<i64>,
    pub needs_collect: bool,
    pub earliest_pin_expiry_micros: Option<i64>,
    pub row_expiry_micros: Option<i64>,
    pub earliest_receipt_reclamation_micros: Option<i64>,
    /// Whether the head holds copies under a retention hold without the record that closes their erase, or a database that serves
    /// has not named the rows that an erase of its family hides.
    pub has_unfinished_erase: bool,
    /// Optional single application due entry.
    pub app_due: Option<AppDue>,
    /// Optional disposal instant for `Ended(Dropped)`.
    pub dispose_at_micros: Option<i64>,
}

/// One pure derivation of what a database owes over any committed state, with or without a writer
/// (Pass C §3.3, T11a, X7-r, Amendment 7).
pub fn derive(input: &DeriveInput, disposition: Disposition) -> DueSet {
    let mut items = Vec::new();
    match disposition {
        Disposition::Ended(EndDisposition::Moved) => return DueSet::empty(),
        Disposition::Ended(EndDisposition::Dropped) => {
            if let Some(at_micros) = input.dispose_at_micros {
                items.push(DuePurpose::Dispose { at_micros });
            }
            return DueSet::from_iter(items);
        }
        Disposition::Serving | Disposition::Parked => {}
    }

    items.extend(due_w33_step::owed(input.has_open_erase, DuePurpose::Erase { due_at_micros: input.erase_due_micros }));
    items.extend(due_w33_step::owed(input.needs_collect, DuePurpose::Collect { due_at_micros: input.collect_due_micros }));
    items.extend(input.earliest_pin_expiry_micros.map(|at_micros| DuePurpose::PinExpiry { at_micros }));
    if disposition == Disposition::Parked && let Some(at_micros) = input.row_expiry_micros {
        items.push(DuePurpose::RowExpiry { at_micros });
    }
    items.extend(input.earliest_receipt_reclamation_micros.map(|at_micros| DuePurpose::ReceiptReclamation { at_micros }));
    items.extend(due_w33_step::owed(input.has_unfinished_erase, DuePurpose::HeldCopies));
    items.extend(input.app_due.clone().map(DuePurpose::App));
    DueSet::from_iter(items)
}

/// Derives a [`DueSet`] by invoking Pass D's pure [`rtdb_reclaim::due_items`] directly and
/// projecting its `DueItem::{Erase, Collect, Dispose}` items into Pass C's [`derive`] (Pass D §2, N6).
pub fn derive_from_reclaim(
    evidence: &rtdb_reclaim::DueEvidence,
    extra: &DeriveInput,
    disposition: Disposition,
) -> DueSet {
    let mut input = extra.clone();
    for item in rtdb_reclaim::due_items(evidence) {
        match item {
            rtdb_reclaim::DueItem::Erase { due, .. } => {
                input.has_open_erase = true;
                input.erase_due_micros = Some(due_w33_step::sooner(input.erase_due_micros, due.0));
            }
            rtdb_reclaim::DueItem::Collect { .. } => {
                input.needs_collect = true;
            }
            rtdb_reclaim::DueItem::Dispose { due, .. } => {
                let at = due_w35_step::disposal_time(due.map(|time| time.0));
                input.dispose_at_micros = Some(due_w33_step::sooner(input.dispose_at_micros, at));
            }
        }
    }
    derive(&input, disposition)
}

/// A read of the database's head that has not started. The pool runs it after it listed the timers and fired entries it may clear, so a
/// deadline the head does not name had ended when it was listed. `None`: an append is undecided, and nothing is cleared.
pub type HeadRead<'a, T> = Pin<Box<dyn Future<Output = Result<Option<T>>> + Send + 'a>>;

/// The deadlines a head holds, each fired one as the deadline it was armed as.
pub struct HeldDeadlines {
    pub armed: Vec<rtdb_row_deadlines::RowDeadlineTimer>,
    /// Fired and still pending.
    pub fired: Vec<rtdb_row_deadlines::RowDeadlineTimer>,
}

/// The writer's sole upward call to the control plane: reports its whole [`DueSet`] as of a
/// [`ReportPosition`], and arms/reconciles Amendment 7 row deadlines; never takes a database turn
/// (Pass C §1.4, §3.4, T16, Amendment 7).
pub trait DueReporter: Send + Sync {
    fn report<'a>(
        &'a self,
        database: Uuid,
        position: ReportPosition,
        set: &'a DueSet,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

    /// Records what an adopted head owes. The adoption armed it already, while the route still named the pool it came from.
    fn record_adopted<'a>(
        &'a self, database: Uuid, position: ReportPosition, set: &'a DueSet,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        self.report(database, position, set)
    }

    /// Arms the `Awake` due of `database`, whose family hold lease outlived `HOLD_ARM_WAIT` (§2.10-H.19 G6), now and in the
    /// pool that holds it. Its live writer then brings the lease up to date, and a successor is seated over a writer that is
    /// gone. `asker` is the issuer that waits. A database whose quarantine was cleared asks for itself, until a writer is seated.
    /// Arming it again arms the same due.
    fn arm_hold_takeover(&self, database: Uuid, asker: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let _ = asker;
        let set = DueSet::from_iter([DuePurpose::Awake { at_micros: 0 }]);
        Box::pin(async move { self.report(database, ReportPosition::cover(0), &set).await })
    }

    /// Arms `issuer`'s erase job now, for a root its own timer does not know exists. Arming it again arms the same due.
    ///
    /// `asker` is the database that the caller acts for, here and in the methods below: `issuer` itself, or a relative whose
    /// head the caller's pool holds. The issuer's pool can be another one, which arms the due only if its own records show
    /// the two in one family.
    fn arm_erase(&self, issuer: Uuid, asker: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let _ = asker;
        let evidence = rtdb_reclaim::DueEvidence {
            database: issuer,
            owed_erases: vec![(issuer, Timestamp(0))],
            collection_pending: false,
            ending: None,
            disposal_remaining: false,
        };
        let set = derive_from_reclaim(&evidence, &DeriveInput::default(), Disposition::Serving);
        Box::pin(async move { self.report(issuer, ReportPosition::cover(0), &set).await })
    }

    /// Whether `error`, an answer of [`Self::arm_erase`], says for certain that no due stands and that to ask again never helps.
    /// Every other error leaves both open.
    fn refuses_for_good(&self, error: &Anomaly) -> bool {
        let _ = error;
        false
    }

    /// Arms collection now after archiving a purge receipt.
    fn arm_erase_collection(&self, issuer: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let set = DueSet::from_iter([DuePurpose::Collect { due_at_micros: None }]);
        Box::pin(async move { self.report(issuer, ReportPosition::cover(0), &set).await })
    }

    /// Arms the due that has a writer of `database` finish an erase: tell the descendants of one that landed, and remove the held
    /// copies of one that did not. It is armed before the first copy and again before the record of every erase, so neither
    /// stands without it. Arming it again arms the same due, and one that fires meanwhile fires again.
    fn arm_held_copies(&self, database: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let set = DueSet::from_iter([DuePurpose::HeldCopies]);
        Box::pin(async move { self.report(database, ReportPosition::cover(0), &set).await })
    }

    /// Arms `after`, a follow-up the erase of `issuer` owes, as a due of `issuer` targeted at its owner (SHARD-v2 R52,
    /// R53). Arming it again arms the same due.
    fn arm_after_erase(&self, issuer: Uuid, after: AfterErase, asker: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let _ = asker;
        let set = DueSet::from_iter([DuePurpose::AfterErase(after)]);
        Box::pin(async move { self.report(issuer, ReportPosition::cover(0), &set).await })
    }

    /// Wakes the issuer to judge the standing retention-hold fences it issued.
    fn arm_hold_fence_close(&self, due: HoldFenceClose, asker: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let _ = asker;
        let set = DueSet::from_iter([DuePurpose::ScopeJob { due: ScopeJobDue::HoldFenceClose(due), at_micros: 0 }]);
        Box::pin(async move { self.report(due.0, ReportPosition::cover(0), &set).await })
    }

    fn arm_index_stage_expiry(
        &self, database: Uuid, expiry: rtdb_typed::model::IndexStageExpiry,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let _ = (database, expiry);
        Box::pin(async {
            Err(rtdb_value::error::Anomaly::from_code(
                rtdb_index::errors::STAGED_INDEX_UNCOVERED,
                "The pool has no index stage expiry sink",
            ))
        })
    }

    /// Arms the due that finishes or takes back a restore of `database` whose process stopped.
    fn arm_restore(&self, _database: Uuid, _at_micros: i64) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async {
            Err(rtdb_value::error::Anomaly::from_code(crate::errors::ROW_DEADLINE_TIMER, "The pool has no sink for the due of a restore"))
        })
    }

    /// Arms the wake for the first automatic expiry that a parked head owes, before that head is public.
    fn arm_row_expiry(&self, database: Uuid, at_micros: i64) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let set = DueSet::from_iter([DuePurpose::RowExpiry { at_micros }]);
        Box::pin(async move { self.report(database, ReportPosition::cover(0), &set).await })
    }

    /// Names a fired slot in the pool before the head does: a restore brings back a fire whose claim it undoes.
    fn record_fired_row_deadline<'a>(
        &'a self,
        database: Uuid,
        row: &'a RowDeadlineDue,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

    fn arm_row_deadline<'a>(
        &'a self,
        _database: Uuid,
        _row: &'a RowDeadlineDue,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async {
            Err(rtdb_value::error::Anomaly::from_code(
                crate::errors::ROW_DEADLINE_TIMER,
                "The pool has no row-deadline timer sink",
            ))
        })
    }

    /// Brings the pool's row deadlines of `database` in step with its slots after an in-place restore. The pool lists what
    /// it stores and only then runs `slots`.
    fn reconcile_row_deadlines<'a>(
        &'a self,
        database: Uuid,
        slots: HeadRead<'a, HeldDeadlines>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

    /// Tells the pool that a settled append of `database` ended these fired slots or removed these armed deadlines
    /// with their rows, so the pool clears their invitations and fired entries. `named` gives the events of `ended` that
    /// the head names again, since a restore can arm one under its own id. The pool lists the timers and only then runs it.
    fn row_deadlines_ended<'a>(
        &'a self,
        database: Uuid,
        ended: &'a [RowDeadlineDue],
        named: HeadRead<'a, std::collections::BTreeSet<Uuid>>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

    /// Clears the pool's stored copies of `database`'s ended row deadlines, which hold row keys, and answers what
    /// is left. `basis` is the history the database still answers from with the places of the rows its erase ended, or
    /// the record that nothing reads it again.
    /// A reporter that arms no row deadline stores no copy.
    fn clear_ended_row_deadlines<'a>(
        &'a self, cell: &'a str, database: Uuid, log: Option<&'a rtdb_log::DatabaseLog>, basis: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>,
        memory: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Pin<Box<dyn Future<Output = Result<rtdb_log::deadline::ReviewedCopies>> + Send + 'a>>;

    /// Whether the database of `log` has a deadline of a row that `erased` names. One without a head is not known. A reporter
    /// that reads no deadline index can't tell, so it refuses.
    fn holds_deadline_of<'a>(
        &'a self, _cell: &'a str, _log: &'a rtdb_log::DatabaseLog, _erased: &'a rtdb_row_deadlines::ErasedRows,
        _memory: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Pin<Box<dyn Future<Output = Result<NamedDeadlines>> + Send + 'a>> {
        Box::pin(async { Err(rtdb_log::log_error(logkeeper_contract::Refusal::Busy)) })
    }
}

/// The leases of every staged index that `head` defines at `cut`, live or not: each stands until its expiry ran. They hold no
/// row of the application.
pub(crate) async fn standing_index_stages(
    head: &rtdb_fold_persisted::HeadState, buffers: &std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>, cut: rtdb_value::coord::TimedCut,
) -> Result<Vec<rtdb_typed::model::IndexStageExpiry>> {
    let registry = rtdb_tx::typed::cells::definitions();
    let catalog = head.catalog().tables().any(|table| *table == registry);
    let live = !catalog && head.live().table_names().any(|table| *table == registry);
    if !registry_step::registry_needed(catalog, live) { return Ok(Vec::new()); }
    let stored = rtdb_fold_persisted::persisted::whole_rows_at_cut(
        head, buffers, memory, &registry, cut.basis.position(), cut.system_time,
    ).await?;
    let mut expiries = Vec::new();
    for defined in rtdb_tx::typed::derive::registry_live_definitions(&stored.rows)?.into_values() {
        for stage in &defined.staged { expiries.push(stage.expiry(&defined.def.table)?); }
    }
    Ok(expiries)
}

/// Arms leases before the append carrying them can become durable.
pub async fn arm_index_stages(
    reporter: &dyn DueReporter, database: Uuid,
    record: &rtdb_format::log_record::ContinuingRecord, sections: &rtdb_history::Entry,
    facts: &dyn rtdb_format::log_record::RecordFacts,
) -> Result<()> {
    use rtdb_typed::{judge::BatchOutcome, submit::{Lineage, Write}};

    let projection = rtdb_format::log_record::record_projection(record, facts)?;
    let Some(tx) = rtdb_tx::log_entry::frame_transaction(&projection, sections)? else { return Ok(()); };
    let Some(frame) = tx.adapter_frame().map(rtdb_tx::adapter::SubmitFrame::decode).transpose()? else {
        return Ok(());
    };
    let BatchOutcome::Writes { writes, .. } = frame.outcome() else { return Ok(()); };
    for write in writes {
        let Write::Define { def, lineage: Lineage::Evolves { staged, .. }, .. } = write else { continue; };
        for stage in staged.iter().filter(|stage| {
            rtdb_index::lifecycle::stage_live_at(tx.receipt().system_time.0, stage.expires_at_micros)
        }) {
            reporter.arm_index_stage_expiry(database, stage.expiry(&def.table)?).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_attachment::due::{DueKey, ReportApplied};
    use rtdb_value::coord::Lsn;

    /// Paired history (failure between due cover and park seal):
    /// - H1: a park writes `Cover(2)` when no prior report exists and fails before `seal_parked_under`; the surviving
    ///   writer at epoch 1 later reports `Sealed(1, 5)` with a new `Erase` obligation, which MUST land rather than be
    ///   dropped as stale below the unconfirmed cover.
    /// - H2: the park at version 2 succeeds and crashes before its post-seal `Sealed(2, 5)` report while delayed
    ///   `Sealed(1, 5)` / `Sealed(1, 6)` reports arrive; `Cover(2)`'s hedged `RowExpiry` MUST remain armed until
    ///   confirmed `Sealed(2, 5)` replaces the cover, after which stale `Sealed(1, 7)` is ignored.
    #[test]
    fn failure_between_due_cover_and_park_preserves_both_surviving_writer_and_park_hedge() {
        let expiry = DueSet::from_iter([DuePurpose::RowExpiry { at_micros: 10 }]);
        let erase = DueSet::from_iter([DuePurpose::Erase { due_at_micros: Some(20) }]);
        let app = DueSet::from_iter([DuePurpose::App(AppDue { at_micros: 500, opaque: vec![1] })]);

        // Initial pre-seal cover stored when no earlier report existed.
        let ReportApplied::Updated { position, set, superseded } =
            DueSet::apply_report(None, ReportPosition::cover(2), expiry.clone())
        else {
            panic!("initial cover must land");
        };
        assert_eq!(position, ReportPosition::cover(2));
        assert!(superseded.is_empty());

        // H1 (failed park): surviving tenure 1 reports new Erase duty; it joins into the unconfirmed cover.
        let ReportApplied::Updated { position: pos_after_h1, set: set_after_h1, superseded } =
            DueSet::apply_report(Some((position, &set)), ReportPosition::sealed(1, Lsn(5)), erase.clone())
        else {
            panic!("surviving tenure report below unconfirmed cover must join its duties");
        };
        assert_eq!(pos_after_h1, ReportPosition::cover(2));
        assert!(superseded.is_empty());
        assert_eq!(set_after_h1, expiry.join(&erase));

        // H2 (landed park, lost exact report): a later delayed report from epoch 1 also joins without dropping RowExpiry.
        let ReportApplied::Updated { position: pos_after_h2, set: set_after_h2, superseded } =
            DueSet::apply_report(Some((pos_after_h1, &set_after_h1)), ReportPosition::sealed(1, Lsn(6)), app.clone())
        else {
            panic!("subsequent lower-tenure report joins without dropping cover hedge");
        };
        assert_eq!(pos_after_h2, ReportPosition::cover(2));
        assert!(superseded.is_empty());
        assert!(set_after_h2.by_key().contains_key(&DueKey::RowExpiry));
        assert!(set_after_h2.by_key().contains_key(&DueKey::Erase));
        assert!(set_after_h2.by_key().contains_key(&DueKey::App));

        // Confirmed successor seal at version 2 replaces the cover cleanly and supersedes old keys.
        let ReportApplied::Updated { position: confirmed_pos, set: confirmed_set, superseded } =
            DueSet::apply_report(Some((pos_after_h2, &set_after_h2)), ReportPosition::sealed(2, Lsn(5)), expiry.clone())
        else {
            panic!("confirmed successor must supersede cover");
        };
        assert_eq!(confirmed_pos, ReportPosition::sealed(2, Lsn(5)));
        assert_eq!(confirmed_set, expiry);
        assert!(superseded.contains(&DueKey::Erase));
        assert!(superseded.contains(&DueKey::App));

        // Once a confirmed Sealed report exists at version 2, any stale epoch-1 report is strictly ignored.
        assert_eq!(
            DueSet::apply_report(Some((confirmed_pos, &confirmed_set)), ReportPosition::sealed(1, Lsn(7)), erase),
            ReportApplied::Ignored,
        );
    }

    #[test]
    fn derive_respects_dispositions() {
        let input = DeriveInput {
            has_open_erase: true,
            erase_due_micros: Some(100),
            row_expiry_micros: Some(33),
            app_due: Some(AppDue { at_micros: 99, opaque: vec![5] }),
            dispose_at_micros: Some(1_000),
            ..DeriveInput::default()
        };

        let serving = derive(&input, Disposition::Serving).by_key();
        let parked = derive(&input, Disposition::Parked).by_key();
        assert!(!serving.contains_key(&DueKey::RowExpiry));
        assert_eq!(parked.get(&DueKey::RowExpiry), Some(&DuePurpose::RowExpiry { at_micros: 33 }));

        let dropped = derive(&input, Disposition::Ended(EndDisposition::Dropped)).by_key();
        assert!(dropped.contains_key(&DueKey::Dispose));
        assert!(!dropped.contains_key(&DueKey::App));

        assert!(derive(&input, Disposition::Ended(EndDisposition::Moved)).is_empty());
    }

    #[test]
    fn derive_from_reclaim_projects_erase_collect_and_dispose_items() {
        use rtdb_reclaim::{CheckedEnding, DueEvidence};
        use rtdb_value::timestamp::Timestamp;

        let db = Uuid::from_u128(10);
        let ancestor = Uuid::from_u128(11);
        let evidence = DueEvidence {
            database: db,
            owed_erases: vec![(db, Timestamp(500)), (ancestor, Timestamp(200))],
            collection_pending: true,
            ending: Some(CheckedEnding::dropped(db, 9, Some(Timestamp(900)))),
            disposal_remaining: true,
        };

        let serving = derive_from_reclaim(&evidence, &DeriveInput::default(), Disposition::Serving).by_key();
        assert_eq!(serving.get(&DueKey::Erase), Some(&DuePurpose::Erase { due_at_micros: Some(200) }));
        assert_eq!(serving.get(&DueKey::Collect), Some(&DuePurpose::Collect { due_at_micros: None }));
        assert!(!serving.contains_key(&DueKey::Dispose));

        let dropped = derive_from_reclaim(&evidence, &DeriveInput::default(), Disposition::Ended(EndDisposition::Dropped)).by_key();
        assert_eq!(dropped.get(&DueKey::Dispose), Some(&DuePurpose::Dispose { at_micros: 900 }));
        assert!(!dropped.contains_key(&DueKey::Erase));
    }

}
