//! The read the cell admits for a session's statements (Pass J §3.1 stage 1), held by the session through this
//! handle until each statement binds and opens the tables it scans; and the unscoped admission that produces one.
//! The session names only this handle: the fold's admitted values pass through it to the query engine.

#[path = "local_cut_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod local_cut_step;

use std::sync::Arc;

use rtdb_fold_core::{erasure::{EraseBasis, LineageErasures}, temporal::time_map::batches_table};
use rtdb_fold_persisted::read::{AdmittedCut, DatabaseCapture, ReadCut};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::id::TableRef};

use super::{DatabaseHandle, head_choice::{InstantHead, StatementPlan, instant_head, same_masks, statement_plan}};
use rtdb_adapter_feeds::{read_capture::{self, UnopenedHead}, read_files::DatabaseFiles};
use rtdb_history::attachment::read_selector::ReadSelector;

/// A read the cell admitted: a cut of one head, or across shards (SHARD-v1 §4) each touched shard's cut at one
/// version. Binding reads its catalog unloaded; a statement opens exactly the stored tables it scans.
#[derive(Clone, Debug)]
pub struct HeldRead(AdmittedCut);

impl HeldRead {
    /// The read's cut: its own at one shard, the version `v_r` across shards.
    pub fn cut(&self) -> ReadCut {
        self.0.cut()
    }

    pub fn floor_held(&self, floor: rtdb_storage_encoding::coord::Cut) -> rtdb_domain::cut_selection::FloorHeld<Anomaly> { self.0.floor_held(floor) }

    /// Commits to the erasure state this read answers under: the admitted family closure and the head's own folded
    /// erases, as every sealed continuation context stamps it.
    pub fn erasure_fingerprint(&self) -> [u8; 32] {
        self.0.head().erasure_fingerprint()
    }

    /// Refuses `rtdb/erased-since-basis` unless this read answers under the erasure state `sealed` committed to when an
    /// earlier page of the same continuation was read: a page re-executed under another mask would shift the rows its
    /// offset skips, so it never answers. Checked before any row of the continuation is read.
    pub fn require_erasure(&self, sealed: [u8; 32]) -> Result<()> {
        if !same_masks(&self.erasure_fingerprint(), &sealed) {
            return Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,
                "An erasure committed since this continuation's first page; re-open the query"));
        }
        Ok(())
    }

    /// The restore incarnation of the exact admitted catalog cut.
    pub fn history_incarnation(&self) -> u64 {
        self.0.head().meta.incarnation_at(self.cut().basis.position())
    }

    /// The admitted read, for the query engine that binds a statement against it and opens its tables.
    pub fn into_admitted(self) -> AdmittedCut {
        self.0
    }

    /// One partition at the admitted cut with the delegated table and its batch records resident.
    pub async fn fragment_capture(&self, table: &TableRef, storage: &DatabaseFiles) -> Result<DatabaseCapture> {
        self.0.open(&[table.clone(), batches_table()], Arc::clone(storage.engine_files())).await
    }

    /// One partition: the catalog part's read at its own cut, with no table resident, over `storage`'s files.
    pub fn catalog_capture(&self, storage: &DatabaseFiles) -> Result<DatabaseCapture> {
        self.0.unloaded(Arc::clone(storage.engine_files()))
    }
}

impl From<AdmittedCut> for HeldRead {
    fn from(cut: AdmittedCut) -> Self {
        Self(cut)
    }
}

impl EraseBasis for HeldRead {
    fn erase_head(&self) -> (rtdb_storage_encoding::coord::Cut, Option<rtdb_storage_encoding::coord::Version>) {
        self.0.erase_head()
    }

    fn erase_masks(&self) -> Arc<LineageErasures> {
        self.0.erase_masks()
    }
}

impl DatabaseHandle {
    /// The admitted cut an unscoped read is served from: the mirrored head's where it admits `at` as the confirmed
    /// head would, the history floor of the mirror's own image included, otherwise that of [`Self::statement_head`]. A floor raised past the mirror only makes a cut
    /// refusable from then on: the mirror's files still hold every version at it.
    pub async fn admit_read(&self, storage: &DatabaseFiles, at: ReadSelector) -> Result<AdmittedCut> {
        let (head, masks_confirmed) = if let Some(mirrored) = self.mirrored_head(at).await? {
            (Arc::new(mirrored), false)
        } else {
            self.statement_head_with_confirmation(at).await?
        };
        let requested = at.required_basis().map(|basis| basis.position());
        let admission = self.statement_admission(&head, requested, masks_confirmed).await?;
        let read = read_capture::admit(&admission.mask(&head), storage, at).await?;
        admission.require_cut(read.cut().basis.position())?;
        Ok(read)
    }

    async fn statement_admission(
        &self, head: &UnopenedHead, requested: Option<u64>, masks_confirmed: bool,
    ) -> Result<rtdb_adapter_feeds::read::ReadAdmission> {
        let floor = self.read_floor(requested).await?;
        Ok(match masks_confirmed {
            true => rtdb_adapter_feeds::read::ReadAdmission::from_confirmed(floor.0, head.erase_masks()),
            false => self.admit_head(floor, head).await?,
        })
    }

    /// The head that a statement at `at` may read, scoped or not.
    ///
    /// A linearizable statement takes the confirmed head. One as of a time promises every commit up to that time, so it
    /// takes the applied head only if that head settles the time ([`crate::head_choice::instant_head`]). Otherwise the
    /// writer confirms its head, and a deposed one refuses `DATABASE_NOT_HELD`. A time that the clock has not reached, and
    /// one past the head of a replica or a cut view, is refused `rtdb/basis-ahead`. Every other statement takes the applied
    /// head and names its cut.
    pub async fn statement_head(&self, at: ReadSelector) -> Result<Arc<UnopenedHead>> {
        self.statement_head_with_confirmation(at).await.map(|(head, _)| head)
    }

    async fn statement_head_with_confirmation(&self, at: ReadSelector) -> Result<(Arc<UnopenedHead>, bool)> {
        match statement_plan(at.point) {
            StatementPlan::Confirm => self.confirm_statement().await,
            StatementPlan::Applied => Ok((self.coalesced_head().await?, false)),
            StatementPlan::Settle(asked) => self.settle_statement(asked).await,
        }
    }

    async fn confirm_statement(&self) -> Result<(Arc<UnopenedHead>, bool)> {
        Ok((Arc::new(self.linearizable_head().await?.into_head()), true))
    }

    async fn settle_statement(&self, asked: i64) -> Result<(Arc<UnopenedHead>, bool)> {
        let applied = self.coalesced_head().await?;
        let last = applied.cut().predecessor_time().map(|time| time.0);
        match instant_head(last, asked, self.is_seat(), self.wall.now().as_micros()) {
            InstantHead::Applied => Ok((applied, false)),
            InstantHead::Confirmed => self.confirm_statement().await,
            InstantHead::Ahead => Err(rtdb_fold_persisted::persisted::basis_ahead()),
        }
    }

    /// The admitted cut from this seated writer's locally published durable head, without a
    /// Logkeeper quorum round or head-register floor RPC.
    ///
    /// Returns `Ok(None)` for a followed replica, a cut view, or whenever the writer does not currently hold a
    /// live, unfenced local committed head. Databases with fork ancestors or a lost predecessor refresh their family
    /// erasure masks so write resolution never reads an ancestor-erased row.
    ///
    /// Callers MUST NOT expose rows, empty-effect outcomes, or resolution errors derived from this
    /// cut without either committing a non-empty Logkeeper append or confirming linearizability
    /// through [`Self::admit_read`].
    pub async fn admit_local_write_cut(&self, storage: &DatabaseFiles) -> Result<Option<AdmittedCut>> {
        let Some(head) = local_cut_step::local_head(self.is_seat(), self.writes.local_committed_head()) else {
            return Ok(None);
        };
        read_capture::admit_local_write(head, self.writes.as_ref(), storage).await.map(Some)
    }
}
