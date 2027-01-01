
use rtdb_read::summary_witness::SummaryWitness;
use rtdb_read::filter::WitnessSelection;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
pub(crate) use {
    rtdb_fold_persisted::meta::{BranchTable, CountRange, GroupedCount, IndexDefinition},
    rtdb_domain::scope::ScopeTagColumn,
};
use rtdb_tx_contract::transaction_api::settlement::Outcome;
use rtdb_domain::scope::DecisionScope;
use {
    rtdb_storage_encoding::{id::Place, coord::Cut as Basis},
    rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp},
    rtdb_storage_encoding::{id::{EntityId, TableRef}, logical::{LogicalType, TimeUnit}, ordered::StructFields, value::Value},
    rtdb_domain::claim::evidence::{Claim, ClaimEvidence, ClaimVerifier},
    rtdb_domain::claim::footprint::ClaimRegion,
};
use rtdb_schema_vocab::SystemColumn;

pub use crate::model::{AnswerFloor, AdapterSubmission, AdapterSubmissionOf, CatalogEffect, Cell, Decision, Declaration,
    Effects, Frame, GrantedTime, Guard, GuardedWrite, GuardedWriteOf,
    PlacedEntity, Row, RowEffect, SideIndexDeclaration, Version, When, Window};
use rtdb_tx_contract::receipt::Receipt;
pub(crate) use crate::model::{AssignedTime, Ungranted};
pub use crate::family::request::{CanonicalRequest, Recorded, RecordedRequest, RecordedSubmission, SubmissionKind};
pub(crate) use crate::family::request::Answered;
pub(crate) use crate::family::refusal::{adapter_refusal, adapter_refusal_of};

use crate::{errors::invalid_record, record_effect::Effect};
use rtdb_tx_contract::identity::TxKey;
use rtdb_tx_contract::valid_time::ValidTime;
use rtdb_domain::retry_identity::RetryIdentity;
use prost::Message as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod adapter_resolve;
mod ended_labels;
pub mod left_counts;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod erasure_ids;
pub mod answer_replay;
pub use adapter_resolve::{
    ADAPTER_RECEIPT_RETENTION, adapter_receipt_retention, live_witness,
};
pub use rtdb_index_witness::footprint::Use;
mod candidate;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod candidate_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod failed_guards;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keyed_row;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod answer_writer;
mod opened;
mod outcome;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recorded;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusal_label;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stated;
pub(crate) mod decide;
pub(crate) mod entry;
mod dated_work;
use rtdb_query::erase::dated_work::DatedUnitAdmission;
pub(crate) use entry::has_trust_batch;
pub use entry::{EntryBatch, Metadata, MetadataSections, is_trust_only_entry, trust_only_entry};
pub mod db_writer;
pub use db_writer::HeadState;

#[cfg(test)]
use rtdb_fold_core::temporal::time_map::receipts_table;
use rtdb_storage_encoding::coord::TimedCut as Cut;
/// The ownership key of a row (SHARD-v2 R57), under a name that leaves this module's `Cell` the value of a column.
pub use rtdb_domain::cell::Cell as RowCell;
pub(crate) use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet};
pub mod peer;
pub(crate) mod frame;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication;
pub(crate) mod receipts;
use receipts::{Slot, StoredReceipt, Vacant, unknown_receipt};
use rtdb_tx_contract::receipt::ReceiptMatch;
pub use receipts::{Lookup, RetryVerdict, read_until};
#[cfg(test)]
pub(crate) use adapter_resolve::check_decision;
mod checked;
mod held;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_change;
mod record_floor;
pub use record_floor::least_put_bytes;
pub use crate::record_codec::RecordRoom;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_shape;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_shown;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod judged;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod one_step;
pub(crate) mod state;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod state_step;
use rtdb_tx_derive::transact_step as step;
pub use state::{
    Applied, MovedAppend, PreparedAppend, RebindableAppend, ReboundAppend, Resolved, TransactState, read_keys_for_write,
};
pub mod system_tables;

/// The authenticated address retained by an answer guard.
#[async_trait::async_trait]
pub trait AnswerHolds: Send + Sync {
    async fn redeem(&self, handle: rtdb_storage_encoding::read_token::AnswerHandle) -> Result<bytes::Bytes>;
}

#[async_trait::async_trait]
impl AnswerHolds for rtdb_reclaim_ledger::held_answers::HeldAnswers {
    async fn redeem(&self, handle: rtdb_storage_encoding::read_token::AnswerHandle) -> Result<bytes::Bytes> {
        self.get(handle).await
    }
}

/// Authenticate the fixed-width handle before reading its named ranges.
pub async fn open_query_replay(
    database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing,
    answers: &dyn AnswerHolds, dependency: &rtdb_read::query_witness::QueryWitness,
    charge: impl FnOnce(usize, usize) -> Result<()>,
) -> Result<rtdb_query::sections::query_witness::QueryReplay> {
    use rtdb_index::guard_token::GuardToken;
    use rtdb_storage_encoding::read_token::{AnswerHandle, AnswerReadToken, AnswerRecipeToken};
    let address = rtdb_token_issuer::open_read_token::<AnswerReadToken>(database, keys, GuardToken::open(&dependency.sealed)?).await?;
    let handle = AnswerHandle::from_bytes(&address)?;
    let recipe = rtdb_token_issuer::open_read_token::<AnswerRecipeToken>(database, keys, &dependency.recipe).await?;
    let held = answers.redeem(handle).await?;
    charge(held.len(), recipe.len())?;
    rtdb_query::sections::query_witness::QueryReplay::open_recorded(handle, &held, &recipe)
}

/// The selection is opaque at wire admission. Check it after opening the authenticated recipe.
async fn open_guard_answer(
    database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing, answers: &dyn AnswerHolds,
    dependency: &rtdb_read::query_witness::QueryWitness, is_writer_bound: bool,
) -> Result<rtdb_query::sections::query_witness::QueryReplay> {
    use rtdb_storage_encoding::read_token::{AnswerReadToken, TokenPayload};

    let answer = open_query_replay(database, keys, answers, dependency, |_, _| Ok(())).await?;
    step::guard_answer(answer.query().is_all_place_series(), is_writer_bound, answer)
        .ok_or_else(AnswerReadToken::invalid)
}

/// Open each distinct guard once for the submission.
async fn open_adapter_guards<S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(
    adapter: &mut AdapterSubmissionOf<S>, database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing,
    answers: &dyn AnswerHolds, is_writer_bound: bool,
) {
    use rtdb_submit::submit::Guard;

    let work = adapter.work.as_ref();
    for guard in adapter.submit.borrow().all_guards() {
        match guard {
            Guard::Witnessed { sealed } => open_witness(&mut adapter.witnesses, work, database, keys, sealed).await,
            Guard::Query(dependency) => {
                open_answer(&mut adapter.answers, work, database, keys, answers, dependency, is_writer_bound).await;
            }
            _ => {}
        }
    }
}

async fn open_witness(
    witnesses: &mut BTreeMap<Vec<u8>, Result<rtdb_tx_derive::model::OpenedWitness>>, work: Option<&rtdb_query::submit::SubmitWork>,
    database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing, sealed: &Vec<u8>,
) {
    if witnesses.contains_key(sealed) { return; }
    let opened = rtdb_token_issuer::open_derived_witness(database, keys, sealed).await;
    charge_opening(work);
    witnesses.insert(sealed.clone(), opened);
}

async fn open_answer(
    opened: &mut BTreeMap<(Vec<u8>, [u8; 32]), Result<rtdb_query::sections::query_witness::QueryReplay>>,
    work: Option<&rtdb_query::submit::SubmitWork>, database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing,
    answers: &dyn AnswerHolds, dependency: &rtdb_read::query_witness::QueryWitness, is_writer_bound: bool,
) {
    if let std::collections::btree_map::Entry::Vacant(slot) = opened.entry(dependency.cache_key()) {
        let answer = open_guard_answer(database, keys, answers, dependency, is_writer_bound).await;
        charge_opening(work);
        slot.insert(answer);
    }
}

fn charge_opening(work: Option<&rtdb_query::submit::SubmitWork>) {
    if let Some(work) = work { work.witness_checked(); }
}

pub async fn open_adapter_witnesses_of<S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(
    mut request: GuardedWriteOf<S>, database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing,
    answers: &dyn AnswerHolds, floor: &AnswerFloor, is_writer_bound: bool,
) -> GuardedWriteOf<S> {
    if let Some(adapter) = &mut request.adapter {
        adapter.answer_floor = floor.clone();
        open_adapter_guards(adapter, database, keys, answers, is_writer_bound).await;
    }
    request
}

pub async fn open_adapter_witnesses(
    request: GuardedWrite, database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing,
    answers: &dyn AnswerHolds, floor: &AnswerFloor, is_writer_bound: bool,
) -> GuardedWrite {
    open_adapter_witnesses_of(request, database, keys, answers, floor, is_writer_bound).await
}

pub const LINEARIZABLE: &str = "linearizable";
pub const RELATIVE_VALID_TIME: &str = "transact.relative-valid-time";
pub const COUNT_RANGE_CONSTRAINT: &str = "declare.constraint.count-range";
pub const GROUPED_COUNT_CONSTRAINT: &str = "declare.constraint.grouped-count";
use rtdb_tx_contract::transaction_api::{TIMED_TRANSACT, TRANSACT_REQUIRES};

#[derive(Clone, Copy)]
pub struct WriteAuthority {
    pub receipt_namespace: [u8; 32],
}

impl WriteAuthority {
    pub fn new(receipt_namespace: [u8; 32]) -> Self {
        Self { receipt_namespace }
    }
}

/// A transaction as its log carries it: its entry's `TxBatch` section embeds it, a record without an entry carries it whole,
/// both as the tx outcome/retry family's `rtdb.tx.TransactionRecord` message ([`TransactionRecord::encode`]).
#[derive(Debug)]
pub enum TransactionRecord {
    Tx(ResolvedTransact),
}

/// The cell of `id`'s row of `table`, whose placement class is `class` (SHARD-v1 §7, SHARD-v2 R57 §1): `RowCell::Home` for a
/// table not placed, otherwise the first eight bytes of its iid, from its locality value, which `cells` holds for a put.
fn row_cell(
    keys: &rtdb_keys::lineage::LineageKeys, table: &TableRef, class: &rtdb_storage_encoding::id::PlacementClass, id: &EntityId,
    cells: Option<&StructFields<Value>>,
) -> Result<RowCell> {
    if class.is_home() {
        return Ok(RowCell::Home);
    }
    Ok(RowCell::At(rtdb_fold_persisted::live::row_iid(keys, table, class, id, cells)?.cell()))
}

#[derive(Clone, Debug)]
pub struct ResolvedTransact {
    fingerprint: [u8; 32],
    /// Its receipt, whose adapter evidence its record does not carry: the submit frame it carries restores it.
    receipt: Receipt,
    /// What it changes beyond its rows, which the head folds ahead of its effects (Pass B §3.4). A record its entry
    /// carries holds none in its batch: the entry carries it as its owners' sections.
    metadata: Metadata,
    effects: Vec<Effect>,
    dated_units: Vec<DatedUnitAdmission>,
    /// What its receipt row depends on: the units of every row it writes and everything its decision read
    /// ([`ResolvedTransact::bind_receipt_units`]). Its record carries them, so every replica writes
    /// the same receipt row, whose `_units` attachment the family mask redacts once an erase closes any of them.
    receipt_units: BTreeSet<Vec<u8>>,
    /// The labels of the stored rows it ends, replaces or erases ([`ended_labels`]), each by its digest under the lineage
    /// secret. Its record carries them, since an erase leaves no row that a replay could read them from.
    ended_labels: BTreeSet<Vec<u8>>,
    receipt_namespace: Option<[u8; 32]>,
    admitted_at: Timestamp,
    census_moment: Timestamp,
    request: Option<RecordedRequest>,
    /// The encoded submit frame of an adapter submission, which its record carries beside the transaction.
    adapter_frame: Option<Vec<u8>>,
    /// Replay must rebuild the sections read by [`EntryBatch::read`], even for an entry with no edits.
    /// A locally decided record shares them with its append when it carries text evidence or row addresses.
    appended: Option<entry::SharedSections>,
    /// The request and submit frame above, once decoded.
    opened: opened::Opened,
}

impl ResolvedTransact {
    /// About how many bytes a plain application batch records, whose staged rows hold `rows` bytes: its request, its
    /// submit frame, the cells of its effects, which its rows hold as well, and the units and labels it names.
    /// Only the framing of each member is left out.
    pub(crate) fn recorded_bytes(&self, rows: u64) -> usize {
        let named = self.receipt_units.iter().chain(&self.ended_labels).fold(0, |sum, name| step::capped_sum(sum, name.len()));
        let request = self.request.as_ref().map_or(0, |request| request.as_bytes().len());
        step::recorded_size(request, self.adapter_frame.as_ref().map_or(0, Vec::len), rows, named)
    }

    /// A single-table ordinary put or delete batch whose effects can be rebound to a later position and system time.
    /// Keep all reads bounded so the judge can validate conflicts purely in memory.
    fn order_independent_row<'a>(&self, request: &'a GuardedWrite) -> Option<&'a TableRef> {
        if !self.is_plain_batch(request) { return None; }
        let table = self.table_of_rows(request)?;
        (self.writes_application_rows(table) && guards_can_rebind(request, table)).then_some(table)
    }

    fn writes_application_rows(&self, table: &TableRef) -> bool {
        self.effects.first().is_some_and(|effect| db_writer::application_event_table(effect).is_some())
            && !db_writer::typed_data_table(table)
    }

    /// Whether the request, its receipt and this record state rows and nothing beside them.
    fn is_plain_batch(&self, request: &GuardedWrite) -> bool {
        step::asks_rows_only(asked_parts(request))
            && step::answers_rows_only(answer_parts(&self.receipt))
            && step::records_rows_only(step::RecordParts {
                metadata: !self.metadata.is_empty(),
                dated: !self.dated_units.is_empty(),
                framed: self.adapter_frame.is_some(),
                appended: self.appended.is_some(),
            })
    }

    /// The one table that the request puts to or deletes from, where the record has just one effect for each of its rows.
    fn table_of_rows<'a>(&self, request: &'a GuardedWrite) -> Option<&'a TableRef> {
        match request.then.rows.as_slice() {
            [RowEffect::Put { table, rows, if_absent: false }] if self.puts_each(table, rows) => Some(table),
            [RowEffect::Delete { table, ids, .. }] if self.deletes_each(table, ids.len()) => Some(table),
            _ => None,
        }
    }

    fn puts_each(&self, table: &TableRef, rows: &[Row]) -> bool {
        step::one_effect_each(self.effects.len(), rows.len())
            && self.effects.iter().all(|effect| puts_row(effect, table))
            && rows.iter().all(states_values_only)
    }

    fn deletes_each(&self, table: &TableRef, rows: usize) -> bool {
        step::one_effect_each(self.effects.len(), rows)
            && self.effects.iter().all(|effect| matches!(effect, Effect::Delete { table: target, .. } if target == table))
    }

    fn bind_order(&mut self, cut: Cut, now: Timestamp, census_moment: Timestamp) {
        self.receipt.basis = cut.basis;
        self.receipt.system_time = cut.system_time;
        self.admitted_at = now;
        self.census_moment = census_moment;
    }

    /// A short list of times or a malformed written basis leaves a partially rebound record.
    /// The caller drops it and decides the request afresh.
    #[must_use]
    fn rebind_order(
        &mut self, cut: Cut, now: Timestamp, census_moment: Timestamp,
        valid_times: Option<&[Interval]>,
    ) -> Option<()> {
        self.bind_order(cut, now, census_moment);
        let basis = cut.basis.to_bytes();
        let mut valid_times = valid_times.map(|times| times.iter());
        for effect in &mut self.effects {
            rebind_effect(effect, next_time(&mut valid_times)?, &basis)?;
        }
        Some(())
    }

    /// A malformed written basis or a missing position in a `$changes` key leaves a partially rebound record.
    /// The caller drops it and decides the request afresh.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    fn rebind_adapter_order(
        &mut self,
        cut: Cut,
        now: Timestamp,
        census_moment: Timestamp,
        encoded_frame: Vec<u8>,
        from_commit: Interval,
        changes_effect_offsets: &[(usize, usize)],
        index_effect_indices: &[usize],
    ) -> Option<()> {
        let digest = rtdb_submit::submit::batch_digest(&encoded_frame);
        self.bind_order(cut, now, census_moment);
        if let Some(rtdb_submit::submit::Evidence::Applied { batch_digest, head, .. }) = &mut self.receipt.adapter {
            *batch_digest = digest;
            *head = outcome::evidence_head(cut);
        }
        self.adapter_frame = Some(encoded_frame);
        self.opened.reframe();
        // Rebuild any row addresses from the rebound staged headers.
        self.appended = None;
        let basis = cut.basis.to_bytes();
        for effect in &mut self.effects {
            if let Effect::Put { cells, .. } = effect { write_basis(cells, &basis)?; }
        }
        move_to_commit(&mut self.effects, index_effect_indices, from_commit);
        rebind_changes(&mut self.effects, cut.basis.position(), from_commit, changes_effect_offsets)
    }

    /// The ordered admission uses the request key, writer clock and canonical fingerprint.
    pub fn admission(&self) -> (&[u8], Timestamp, [u8; 32]) {
        (self.receipt.key.as_bytes(), self.admitted_at, self.fingerprint)
    }

    /// The recorded instant that weights this batch's census deltas.
    pub fn census_moment(&self) -> Timestamp { self.census_moment }

    /// What the record keeps of its request.
    pub fn recorded_request(&self) -> Option<&RecordedRequest> { self.request.as_ref() }

    /// What this record would keep of `request`, had `request` received its answer. It equals
    /// [`ResolvedTransact::recorded_request`] only where every part of the two requests is the same.
    pub fn recorded_form(&self, request: &GuardedWrite) -> Option<RecordedRequest> {
        RecordedRequest::of(request, self.answered()?).ok()
    }

    /// The arm that the submit frame kept. A record without a frame kept none, and one that does not decode answers nothing.
    fn answered(&self) -> Option<Answered> {
        Some(self.submit_frame().ok()?.map_or(Answered::Refused, |frame| Answered::of(frame.outcome())))
    }

    /// The place its receipt row is anchored at: the one its request named, else `Home`.
    pub fn anchor(&self) -> Place { self.request.as_ref().map_or(Place::Home, RecordedRequest::anchor) }

    pub fn adapter_frame(&self) -> Option<&[u8]> { self.adapter_frame.as_deref() }

    pub fn effects(&self) -> &[Effect] { &self.effects }

    /// The write admission committed with this record's application events, if it carries any.

    pub(crate) fn text_erase(&self) -> Option<&rtdb_fold_persisted::sections::TextEraseCorrections> {
        self.appended.as_ref()?.text_erase.as_ref()
    }

    pub(crate) fn text_writes(&self) -> Option<&rtdb_fold_persisted::sections::TextWriteUpdates> {
        self.appended.as_ref()?.text_writes.as_ref()
    }

    /// The payload-free addresses of the row events this record's commit wrote, with the writer receipts its coordinator signed
    /// (SHARD-v2 R61): the whole commit's on a decided record, the share holder's own rows' on a share or an adopted copy.
    pub fn row_addresses(&self) -> Option<&rtdb_fold_persisted::sections::RowAddresses> {
        self.appended.as_ref()?.row_addresses.as_ref()
    }

    /// What it changes beyond its rows: its definitions, scoped hold and control edits.
    pub fn metadata(&self) -> &Metadata { &self.metadata }

    /// The placement classes it declares, which key its tables' rows from then on.
    pub fn declared_placements(&self) -> BTreeMap<TableRef, rtdb_storage_encoding::id::PlacementClass> {
        self.effects.iter().filter_map(|effect| match effect {
            Effect::Place { table, placement } => Some((table.clone(), placement.clone())),
            _ => None,
        }).collect()
    }

    /// The rows its puts and deletes write; a put without an `_id` is refused.
    pub fn written_rows(&self) -> Result<BTreeSet<(TableRef, EntityId)>> {
        self.effects.iter().filter_map(|effect| match effect {
            Effect::Put { table, cells, .. } => Some(cells.get("_id")
                .ok_or_else(|| Anomaly::from_code(crate::errors::TRANSACTION_ROW, "A put has no _id"))
                .and_then(|id| id.entity_id())
                .map(|id| (table.clone(), id))),
            Effect::Delete { table, id, .. } | Effect::DeletePlaced { table, id, .. } => Some(Ok((table.clone(), id.clone()))),
            Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::EraseVersions { .. }
            | Effect::CountGroup { .. } | Effect::Place { .. }
            | Effect::CensusIndex { .. } | Effect::FamilyErase { .. } | Effect::RowsOwed { .. } | Effect::FoldExpired { .. } => None,
        }).collect()
    }

    pub fn erases(&self) -> bool { self.effects.iter().any(Effect::is_erase) }

    /// The most by which the ledger entry of this transaction's erase raises what its readers hold
    /// (`LineageErasures::subjects`): each row and each exact version as a mask and as a boundary, each closed unit, and the
    /// entry with what it keeps beside them. An erase that leaves its rows to later records counts them here, so none of
    /// those is refused for room.
    pub fn ledger_subjects(&self) -> usize {
        let rows = self.effects.iter().map(row_subjects).fold(0, step::capped_sum);
        let units = crate::record_effect::closed_by(&self.effects).len();
        let resolutions = self.effects.iter().filter(|effect| is_family_erase(effect)).count();
        // The entry that names the last rows resolves the erase and closes its units again. Every part before it costs less
        // than the versions that it names are counted above.
        let owes_rows = self.effects.iter().any(|effect| matches!(effect, Effect::RowsOwed { .. }));
        rtdb_fold_core::erasure::Held {
            rows,
            entries: step::entry_count(owes_rows),
            closed: units,
            erases: usize::from(units != 0),
            erase_units: units,
            resolutions: step::resolution_count(resolutions, owes_rows),
            parts: step::part_count(resolutions, owes_rows),
        }.subjects()
    }

    pub fn receipt(&self) -> &Receipt { &self.receipt }

    pub fn tx_key(&self) -> TxKey {
        TxKey { namespace: self.receipt_namespace, key: self.receipt.key.clone() }
    }

    pub fn receipt_namespace(&self) -> Option<[u8; 32]> { self.receipt_namespace }
}

fn asked_parts(request: &GuardedWrite) -> step::AskedParts {
    use crate::time_window::TimeWindow;
    step::AskedParts {
        adapter: request.adapter.is_some(),
        windowed: TimeWindow::of(request) != TimeWindow::OPEN || request.window.not_before.is_some(),
        placed: request.anchor != Place::Home,
        otherwise: !request.otherwise.is_empty(),
        catalog: !request.then.catalog.is_empty(),
    }
}

fn answer_parts(receipt: &Receipt) -> step::AnswerParts {
    step::AnswerParts {
        applied: matches!(receipt.outcome, Outcome::Then),
        replayed: receipt.replayed,
        erases: receipt.erasure.is_some(),
        adapter: receipt.adapter.is_some(),
        reserved: receipt.reservation_guard.is_some(),
    }
}

/// Whether a row names no units and each of its cells is a value, not one that its decision has to find.
fn states_values_only(row: &Row) -> bool {
    !row.cells.contains_key(rtdb_schema::model::UNITS) && row.cells.values().all(|cell| matches!(cell, Cell::Value(_)))
}

/// Whether the judge can check every guard of the request again in memory.
fn guards_can_rebind(request: &GuardedWrite, table: &TableRef) -> bool {
    request.guards.iter().all(|guard| step::is_rebindable_guard(matches!(guard, Guard::Unchanged(_)), is_version_of(guard, table)))
        && request.requires.iter().all(|guard| is_version_of(guard, table))
}

/// Whether a guard tests one version of `table` at a stated valid time.
fn is_version_of(guard: &Guard, table: &TableRef) -> bool {
    matches!(guard, Guard::Version { table: source, valid_at: Some(_), .. } if source == table)
}

/// Whether an effect puts a row of `table` that carries its written basis.
fn puts_row(effect: &Effect, table: &TableRef) -> bool {
    matches!(effect, Effect::Put { table: target, cells, .. } if target == table && cells.contains_key(SystemColumn::WrittenBasis.name()))
}

fn is_family_erase(effect: &Effect) -> bool { matches!(effect, Effect::FamilyErase { .. }) }

/// The next valid time of a rebound batch. Inner `None` keeps the time of each effect, and outer `None` ends short times.
fn next_time(times: &mut Option<std::slice::Iter<'_, Interval>>) -> Option<Option<Interval>> {
    match times {
        Some(times) => Some(Some(*times.next()?)),
        None => Some(None),
    }
}

fn write_basis(cells: &mut StructFields<Value>, basis: &[u8; Basis::WIDTH]) -> Option<()> {
    let Value::Binary(bytes) = cells.get_mut(SystemColumn::WrittenBasis.name())? else { return None };
    let slot: &mut [u8; Basis::WIDTH] = bytes.as_mut_slice().try_into().ok()?;
    *slot = *basis;
    Some(())
}

#[test]
fn rebinding_preserves_the_basis_buffer_and_rejects_malformed_cells() {
    let name = SystemColumn::WrittenBasis.name();
    let prior = Basis::new([1; 16], 1).to_bytes().to_vec();
    let buffer = prior.as_ptr();
    let mut cells = StructFields::from([(name.to_owned(), Value::Binary(prior))]);
    let next = Basis::new([1; 16], 2).to_bytes();
    write_basis(&mut cells, &next).unwrap();
    let Some(Value::Binary(bytes)) = cells.get(name) else { panic!("missing written basis") };
    assert_eq!(bytes.as_ptr(), buffer);
    assert_eq!(bytes.as_slice(), next.as_slice());
    cells.insert(name.to_owned(), Value::Binary(vec![1; Basis::WIDTH - 1]));
    assert!(write_basis(&mut cells, &next).is_none());
    cells.insert(name.to_owned(), Value::Utf8(String::new()));
    assert!(write_basis(&mut cells, &next).is_none());
    cells.clear();
    assert!(write_basis(&mut cells, &next).is_none());
}

fn move_to_commit(effects: &mut [Effect], indices: &[usize], from_commit: Interval) {
    for &index in indices {
        if let Some(Effect::Put { valid, .. }) = effects.get_mut(index) { *valid = from_commit; }
    }
}

/// Gives an effect its new valid time and, to a put, the new basis.
fn rebind_effect(effect: &mut Effect, updated: Option<Interval>, basis: &[u8; Basis::WIDTH]) -> Option<()> {
    match effect {
        Effect::Put { valid, cells, .. } => {
            set_time(valid, updated);
            write_basis(cells, basis)?;
        }
        Effect::Delete { valid, .. } => set_time(valid, updated),
        _ => {}
    }
    Some(())
}

fn set_time(valid: &mut Interval, updated: Option<Interval>) {
    if let Some(updated) = updated { *valid = updated; }
}

/// Writes `position` into the key of each `$changes` row, at its offset. `None` where a key holds no position there.
fn rebind_changes(effects: &mut [Effect], position: u64, from_commit: Interval, offsets: &[(usize, usize)]) -> Option<()> {
    let position = position.to_be_bytes();
    for &(index, offset) in offsets {
        if let Some(Effect::Put { valid, cells, .. }) = effects.get_mut(index) {
            *valid = from_commit;
            if let Some(Value::Binary(bytes)) = cells.get_mut("_id") {
                *bytes.get_mut(offset..)?.first_chunk_mut::<8>()? = position;
            }
        }
    }
    Some(())
}

/// What one effect takes of the ledger for the rows that it erases, each as a mask and as a boundary.
fn row_subjects(effect: &Effect) -> usize {
    match effect {
        Effect::Erase { .. } | Effect::EraseIid { .. } => 2,
        Effect::EraseVersions { versions, .. } => step::version_subjects(versions.len()),
        Effect::RowsOwed { subjects } => step::capped_size(*subjects),
        _ => 0,
    }
}

fn feature_required(feature: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FEATURE_REQUIRED, format!("Required feature {feature} is unavailable"))
}

#[cfg(any(test, feature = "test-support"))]
#[path = "transact/tests/pairs/batches.rs"]
pub mod batches;

#[cfg(test)]
mod tests;
