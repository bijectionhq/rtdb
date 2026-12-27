use rtdb_value::admission::ClientAdmissionTag;
use rtdb_typed::summary_witness::SummaryWitness;
use rtdb_typed::filter::WitnessSelection;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
pub(crate) use {
    rtdb_fold_persisted::meta::{BranchTable, CountRange, GroupedCount, IndexDefinition},
    rtdb_value::scope::ScopeTagColumn,
};
use crate::transaction_api::settlement::Outcome;
use rtdb_value::scope::DecisionScope;
use {
    rtdb_value::{scope::ScopeGrant, error::{Anomaly, Result}, id::{EntityId, Place, TableRef}, time::Interval, logical::{LogicalType, TimeUnit}, ordered::StructFields, timestamp::Timestamp, value::Value, coord::Cut as Basis},
    rtdb_keys::claims::{Claim, ClaimEvidence, ClaimVerifier},
    rtdb_value::claim::ClaimRegion,
    rtdb_format::SystemColumn,
};

pub use crate::model::{
    AnswerFloor,
    AdapterSubmission, BindingRetirement, CatalogEffect, Cell, ClientAdmission, Decision, Declaration,
    Effects, FenceAdmission, FenceEnrollment, FenceGate, FencePremises, FiringRefusal, Frame, GrantedTime, Guard,
    GuardRound, GuardedWrite, HeldCopiesAhead, LayoutRead, LiveWitness, PlacedEntity,
    Receipt, Row, RowEffect, SideIndexDeclaration, Version, When, Window,
    firing_sources_retired, recorded_admission, reservation_deferred,
    reservation_order_refusal, reservation_refused, reservation_restored, reservation_succeeded, seal_layout_read,
};
pub(crate) use crate::model::{AssignedTime, OpenedWitness, Ungranted, open_layout_witness};
pub use crate::family::request::{CanonicalRequest, Recorded, RecordedRequest, RecordedSubmission, SubmissionKind};
pub(crate) use crate::family::request::Answered;
pub(crate) use crate::family::refusal::{adapter_refusal, adapter_refusal_of};

use crate::{errors::invalid_record, ledger::TxKey, record_effect::Effect, valid_time::ValidTime};
use rtdb_value::retry_identity::RetryIdentity;
use prost::Message as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod adapter_resolve;
mod ended_labels;
pub mod left_counts;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod erasure_ids;
pub use adapter_resolve::erasure::retained_hold_versions;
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
mod fence_gate;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fence_premise;
pub use fence_premise::must_enroll;
mod fences;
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
use rtdb_typed::erase::dated_work::DatedUnitAdmission;
pub(crate) use entry::has_trust_batch;
pub use entry::{EntryBatch, Metadata, MetadataSections, is_trust_only_entry, trust_only_entry};
pub mod db_writer;
pub use db_writer::HeadState;

use rtdb_fold_core::temporal::time_map::receipts_table;
use rtdb_value::coord::TimedCut as Cut;
/// The ownership key of a row (SHARD-v2 R57), under a name that leaves this module's `Cell` the value of a column.
pub use rtdb_value::cell::Cell as RowCell;
pub(crate) use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet};
pub mod peer;
pub(crate) mod frame;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication;
pub(crate) mod receipts;
use receipts::{Slot, StoredReceipt, Vacant, unknown_receipt};
use crate::ledger::admit_key as _;
pub use receipts::{Lookup, ReceiptMatch, RetryVerdict, optional_receipt, read_until, require_retained_staging_release};
pub use adapter_resolve::probe_single_log_descendant_bindings;
#[cfg(test)]
pub(crate) use adapter_resolve::check_decision;
mod checked;
mod held;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_change;
mod record_floor;
pub use record_floor::least_put_bytes;
pub use rtdb_log::segment_log::RecordRoom;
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transact_step;
use transact_step as step;
pub use state::{
    Applied, MovedAppend, PreparedAppend, RebindableAppend, ReboundAppend, Resolved, TransactState, read_keys_for_write,
};
pub mod system_tables;

/// Custody of the authenticated address presented by an answer guard.
#[async_trait::async_trait]
pub trait AnswerHolds: Send + Sync {
    async fn redeem(&self, handle: rtdb_index::read_token::AnswerHandle) -> Result<bytes::Bytes>;
}

#[async_trait::async_trait]
impl AnswerHolds for rtdb_reclaim_ledger::held_answers::HeldAnswers {
    async fn redeem(&self, handle: rtdb_index::read_token::AnswerHandle) -> Result<bytes::Bytes> {
        self.get(handle).await
    }
}

/// Authenticate the fixed-width handle before reading its named ranges.
pub async fn open_adapter_answer(
    database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing,
    answers: &dyn AnswerHolds, sealed: &[u8], recipe: &[u8],
) -> Result<rtdb_typed::recorded_answer::RecordedAnswer> {
    use rtdb_index::{guard_token::GuardToken, read_token::{AnswerHandle, AnswerReadToken, AnswerRecipeToken}};
    let address = rtdb_unit_store::crypt::tokens::open_read_token::<AnswerReadToken>(database, keys, GuardToken::open(sealed)?).await?;
    let handle = AnswerHandle::from_bytes(&address)?;
    let recipe = rtdb_unit_store::crypt::tokens::open_read_token::<AnswerRecipeToken>(database, keys, recipe).await?;
    let held = answers.redeem(handle).await?;
    rtdb_typed::recorded_answer::RecordedAnswer::open_recorded(handle, &held, &recipe)
}

/// Open only the guards needed by the ordered round, or every submitted guard for eager admission.
async fn open_adapter_guards(
    adapter: &mut AdapterSubmission, database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing,
    answers: &dyn AnswerHolds, round: Option<GuardRound>, is_writer_bound: bool,
) {
    use rtdb_typed::submit::{Branch, Guard};
    use rtdb_unit_store::crypt::tokens;

    let submit = &adapter.submit;
    let guards = submit.selection_guards().filter(|_| round.is_none_or(|round| round == GuardRound::Selection))
        .chain([Branch::Primary, Branch::Alternative].into_iter()
            .filter(|branch| round.is_none_or(|round| round == GuardRound::Arm(*branch)))
            .flat_map(move |branch| submit.arm_observations(branch)));
    for guard in guards {
        match guard {
            Guard::Witnessed { sealed } if !adapter.witnesses.contains_key(sealed) => {
                let opened = match tokens::open_derived_witness(database, keys, sealed).await {
                    Ok(witness) => Ok(OpenedWitness::Derived(witness)),
                    Err(error) if error.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness)) =>
                        open_layout_witness(database, keys, sealed).await.map(OpenedWitness::ReactionLayout),
                    Err(error) => Err(error),
                };
                if let Some(work) = &adapter.work { work.witness_checked(); }
                adapter.witnesses.insert(sealed.clone(), opened);
            }
            Guard::Answer { sealed, recipe } => {
                let key = (sealed.clone(), rtdb_typed::recorded_answer::recipe_digest(recipe));
                if !adapter.answers.contains_key(&key) {
                    // Guard::Answer is opaque at wire admission. Recheck the
                    // authenticated selection before it can enter any deciding arm.
                    let opened = open_adapter_answer(database, keys, answers, sealed, recipe).await.and_then(|answer| {
                        use rtdb_index::read_token::{AnswerReadToken, TokenPayload};
                        if answer.query().is_all_place_series() && !is_writer_bound {
                            return Err(AnswerReadToken::invalid());
                        }
                        Ok(answer)
                    });
                    if let Some(work) = &adapter.work { work.witness_checked(); }
                    adapter.answers.insert(key, opened);
                }
            }
            _ => {}
        }
    }
}

impl GuardedWrite {
    pub fn with_publication_premises<'a>(mut self, parts: impl IntoIterator<Item = &'a crate::publication::Part>) -> Result<Self> {
        let adapter = self.adapter.as_mut().filter(|adapter| adapter.publication_manifest.is_some()).ok_or_else(invalid_record)?;
        for part in parts {
            if let Some(expected) = part.expected_incarnation() {
                if adapter.fences.expected_incarnation.is_some_and(|existing| existing != expected) {
                    return Err(rtdb_value::error::Anomaly::from_code(
                        rtdb_typed::errors::INCARNATION_CHANGED, "Publication parts name different database incarnations",
                    ));
                }
                adapter.fences.expected_incarnation = Some(expected);
            }
            adapter.fences.claims.extend_from_slice(part.fence_claims());
        }
        Ok(self)
    }

    /// The publication intent a typed Publish's receipt row retains: its intent bound to its custody dependency and client admission
    /// tag. `None` for a request that publishes nothing.
    pub(crate) fn retained_publication_intent(&self) -> Option<[u8; 32]> {
        let adapter = self.adapter.as_ref()?;
        Some(crate::publication::retained_intent(adapter.publication_intent?, adapter.custody_edep, self.client_admission_digest()))
    }

    /// The transaction an adapter submission by `principal` resolves as, under its principal-scoped receipt key.
    pub fn adapter(principal: [u8; 32], submit: rtdb_typed::submit::Submit) -> Self {
        Self::adapter_admitted(principal, submit, rtdb_value::scope::DecisionScope::unrestricted())
    }

    pub fn adapter_admitted(
        principal: [u8; 32], submit: rtdb_typed::submit::Submit, visibility: rtdb_value::scope::DecisionScope,
    ) -> Self {
        Self::typed_request(principal, submit, None, visibility)
    }

    pub fn publication_admitted(
        principal: [u8; 32], submit: rtdb_typed::submit::Submit, manifest: [u8; 32],
        tail: Option<&crate::publication::Part>, visibility: DecisionScope,
    ) -> Self {
        let intent = crate::publication::publish_intent(manifest, tail, submit.within);
        Self::typed_request(principal, submit, Some((manifest, intent)), visibility)
    }

    pub fn reuse_staged_guards<'a>(
        mut self, entries: impl IntoIterator<Item = (&'a crate::publication::Part, &'a rtdb_fold_persisted::history::StagedUnchangedPrefix)>,
    ) -> Result<Self> {
        let submission = self.adapter.as_mut().filter(|submission| submission.publication_manifest.is_some())
            .ok_or_else(invalid_record)?;
        for (part, prefix) in entries {
            let guards: Vec<_> = part.guards().collect();
            Self::reuse_unchanged(submission, &guards, prefix)?;
            Self::reuse_absent(submission, &guards, prefix)?;
        }
        Ok(self)
    }

    fn reuse_unchanged(
        submission: &mut AdapterSubmission, guards: &[&rtdb_typed::submit::Guard],
        prefix: &rtdb_fold_persisted::history::StagedUnchangedPrefix,
    ) -> Result<()> {
        for &index in &prefix.guards {
            let Some(rtdb_typed::submit::Guard::Unchanged { predicate, since }) = guards.get(index as usize).copied()
                else { return Err(invalid_record()); };
            if !step::proves_since(*since, prefix.through) { return Err(invalid_record()); }
            let cached = submission.staged_unchanged.entry((predicate.clone(), *since)).or_insert((prefix.through, prefix.mask));
            if step::proves_more(prefix.through, cached.0) { *cached = (prefix.through, prefix.mask); }
        }
        Ok(())
    }

    fn reuse_absent(
        submission: &mut AdapterSubmission, guards: &[&rtdb_typed::submit::Guard],
        prefix: &rtdb_fold_persisted::history::StagedUnchangedPrefix,
    ) -> Result<()> {
        for &index in &prefix.absent_guards {
            let Some(rtdb_typed::submit::Guard::Absent { predicate }) = guards.get(index as usize).copied()
                else { return Err(invalid_record()); };
            if predicate.pinned_keys().is_some() { return Err(invalid_record()); }
            let cached = submission.staged_absent.entry(predicate.clone()).or_insert((prefix.through, prefix.mask));
            if step::proves_more(prefix.through, cached.0) { *cached = (prefix.through, prefix.mask); }
        }
        Ok(())
    }

    fn typed_request(
        principal: [u8; 32], mut submit: rtdb_typed::submit::Submit,
        publication: Option<([u8; 32], [u8; 32])>, visibility: DecisionScope,
    ) -> Self {
        submit.resolve_literal_unions();
        let (publication_manifest, publication_intent) = publication.unzip();
        Self {
            key: rtdb_typed::submit::receipt_key(&principal, &submit.retry_key),
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            then: Effects::default(),
            otherwise: Effects::default(),
            requires: Vec::new(),
            adapter: Some(AdapterSubmission {
                principal, span: None, submit, custody_edep: None, decision: None, generation_lease: None, work: None, append: Default::default(), publication_manifest, publication_intent, publication_settlement: None,
                fences: FencePremises::default(), fence_gate: None, fence_admission: None, fence_read_count: None, fence_actor: None,
                publication_live_until: None,
                staged_unchanged: Default::default(), staged_absent: Default::default(), visibility,
                witnesses: Default::default(), answers: Default::default(), answer_floor: Default::default(),
                turn: Default::default(), closed_ancestors: false, binding_retirement: None, binding_adoption: None, hold_family: None, looked_up: None, held_copies: None,
            }),
            request_digest: None,
            request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
        }
    }

    pub async fn open_adapter_witnesses(
        mut self, database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing,
        answers: &dyn AnswerHolds, floor: &AnswerFloor, is_writer_bound: bool,
    ) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.answer_floor = floor.clone();
            open_adapter_guards(adapter, database, keys, answers, None, is_writer_bound).await;
        }
        self
    }

    /// Judges its key as one no receipt answers ([`crate::ledger::admit_key`]).
    pub fn admit_key(
        &self, witnessed_lower: Timestamp, meta: &DbHead,
    ) -> std::result::Result<(), crate::ledger::SubmitRefusal> {
        crate::ledger::admit_key(&self.key, witnessed_lower, meta.effective_retry_floor(), meta.readable_window())
    }
}

pub const LINEARIZABLE: &str = "linearizable";
pub const RELATIVE_VALID_TIME: &str = "transact.relative-valid-time";
pub const COUNT_RANGE_CONSTRAINT: &str = "declare.constraint.count-range";
pub const GROUPED_COUNT_CONSTRAINT: &str = "declare.constraint.grouped-count";
use crate::transaction_api::{TIMED_TRANSACT, TRANSACT_REQUIRES};

#[derive(Clone, Copy)]
pub struct WriteAuthority<'a> {
    pub receipt_namespace: [u8; 32],
    pub labels: Option<&'a ScopeGrant>,
}

impl WriteAuthority<'_> {
    pub fn all_labels(receipt_namespace: [u8; 32]) -> Self {
        Self { receipt_namespace, labels: None }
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
    keys: &rtdb_keys::lineage::LineageKeys, table: &TableRef, class: &rtdb_value::id::PlacementClass, id: &EntityId,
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
    /// What each of its erases took from the holds, by the erase's operation. Its record carries it for the ledger entry,
    /// and neither its receipt nor its submit frame names it.
    held_losses: BTreeMap<u32, rtdb_typed::held_losses::HeldLosses>,
    /// The Control-signed authority used at the original issuer decision.
    write_admission: Option<rtdb_format::event::EventAdmission>,
    /// The firing gate's keyed source retirements, carried only by the frameless refused entry of the firing it
    /// refused with `ReactionSourcesRetired`.
    reaction_retirements: Option<rtdb_fold_persisted::history::ReactionRetirements>,
    receipt_namespace: Option<[u8; 32]>,
    admitted_at: Timestamp,
    census_moment: Timestamp,
    request: Option<RecordedRequest>,
    /// The encoded submit frame of an adapter submission, which its record carries beside the transaction.
    adapter_frame: Option<Vec<u8>>,
    /// The metadata sections of the entry this record was read from, which staging it again must build alike (Pass B
    /// §3.4): set only by [`EntryBatch::read`]; absent from a record decided here or carried whole by a
    /// cross-shard share.
    appended: Option<MetadataSections>,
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
        let is_application = self.effects.first().is_some_and(|effect| db_writer::application_event_table(effect).is_some());
        (is_application && !db_writer::typed_data_table(table) && guards_can_rebind(request, table)).then_some(table)
    }

    /// Whether the request, its receipt and this record state rows and nothing beside them.
    fn is_plain_batch(&self, request: &GuardedWrite) -> bool {
        step::asks_rows_only(asked_parts(request))
            && step::answers_rows_only(answer_parts(&self.receipt))
            && step::records_rows_only(step::RecordParts {
                metadata: !self.metadata.is_empty(),
                dated: !self.dated_units.is_empty(),
                retires: self.reaction_retirements.is_some(),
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
            && self.effects.iter().all(|effect| matches!(
                effect,
                Effect::Put { table: target, cells, .. }
                    if target == table && cells.contains_key(SystemColumn::WrittenBasis.name())
            ))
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

    /// `None` where `valid_times` does not name a time for each effect: the record is then half rebound, and its caller
    /// drops it and decides the request afresh.
    #[must_use]
    fn rebind_order(
        &mut self, cut: Cut, now: Timestamp, census_moment: Timestamp,
        valid_times: Option<&[Interval]>,
    ) -> Option<()> {
        self.bind_order(cut, now, census_moment);
        let basis_value = matches!(self.effects.first(), Some(Effect::Put { .. }))
            .then(|| Value::Binary(cut.basis.to_bytes().to_vec()));
        let mut valid_times = valid_times.map(|times| times.iter());
        for effect in &mut self.effects {
            let updated = match &mut valid_times {
                Some(times) => Some(*times.next()?),
                None => None,
            };
            rebind_effect(effect, updated, basis_value.as_ref());
        }
        Some(())
    }

    /// `None` where a `$changes` key holds no position at its offset: the record is then half rebound, and its caller
    /// drops it and decides the request afresh.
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
        let digest = rtdb_typed::submit::batch_digest(&encoded_frame);
        self.bind_order(cut, now, census_moment);
        if let Some(rtdb_typed::submit::Evidence::Applied { batch_digest, head, .. }) = &mut self.receipt.adapter {
            *batch_digest = digest;
            *head = outcome::evidence_head(cut);
        }
        self.adapter_frame = Some(encoded_frame);
        self.opened.reframe();
        // Rebuild any row addresses from the rebound staged headers.
        self.appended = None;
        let basis_value = Value::Binary(cut.basis.to_bytes().to_vec());
        for effect in &mut self.effects {
            if let Effect::Put { cells, .. } = effect {
                cells.insert(SystemColumn::WrittenBasis.name().into(), basis_value.clone());
            }
        }
        for &index in index_effect_indices {
            if let Some(Effect::Put { valid, .. }) = self.effects.get_mut(index) {
                *valid = from_commit;
            }
        }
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
        let answered = self.submit_frame().ok()?.map_or(Answered::Refused, |frame| Answered::of(frame.outcome()));
        RecordedRequest::of(request, answered).ok()
    }

    /// The place its receipt row is anchored at: the one its request named, else `Home`.
    pub fn anchor(&self) -> Place { self.request.as_ref().map_or(Place::Home, RecordedRequest::anchor) }

    pub fn adapter_frame(&self) -> Option<&[u8]> { self.adapter_frame.as_deref() }

    pub fn effects(&self) -> &[Effect] { &self.effects }

    /// The firing gate's keyed source retirements this refused record carries.
    pub fn reaction_retirements(&self) -> Option<&rtdb_fold_persisted::history::ReactionRetirements> {
        self.reaction_retirements.as_ref()
    }

    /// The write admission committed with this record's application events, if it carries any.
    pub fn write_admission(&self) -> Option<&rtdb_format::event::EventAdmission> { self.write_admission.as_ref() }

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

    /// The rows it removes, whose row deadlines end with it, and the single deadlines that it ends ([`db_writer::row_removals`]).
    pub fn row_removals(&self) -> rtdb_row_deadlines::RowRemovals {
        let cut = self.receipt.timed_cut();
        db_writer::row_removals(cut, &self.metadata, &self.effects, db_writer::ended_addresses(&self.receipt))
    }

    /// The placement classes it declares, which key its tables' rows from then on.
    pub fn declared_placements(&self) -> BTreeMap<TableRef, rtdb_value::id::PlacementClass> {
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
            | Effect::CensusIndex { .. } | Effect::FamilyErase { .. } | Effect::RowsOwed { .. } | Effect::HeldCopies { .. } | Effect::FoldExpired { .. }
            | Effect::BindingPremise { .. } | Effect::LineageAttach(_) => None,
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
        let resolutions = self.effects.iter().filter(|effect| matches!(effect, Effect::FamilyErase { .. })).count();
        // The entry that names the last rows resolves the erase and closes its units again. Every part before it costs less
        // than the versions that it names are counted above.
        let owes_rows = self.effects.iter().any(|effect| matches!(effect, Effect::RowsOwed { .. }));
        rtdb_fold_core::erasure::Held {
            rows,
            entries: step::entry_count(owes_rows),
            custody: step::custody_count(self.custody_edep().is_some(), owes_rows),
            closed: units,
            erases: usize::from(units != 0),
            erase_units: units,
            resolutions: step::resolution_count(resolutions, owes_rows),
            parts: step::part_count(resolutions, owes_rows),
            generations: self.metadata.generation_floors().map_or(0, |arm| arm.purged().len()),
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
        cancels: !receipt.cancelled_deadlines.is_empty(),
    }
}

/// Whether a row names no units and each of its cells is a value, not one that its decision has to find.
fn states_values_only(row: &Row) -> bool {
    !row.cells.contains_key(rtdb_typed::model::UNITS) && row.cells.values().all(|cell| matches!(cell, Cell::Value(_)))
}

/// Whether the judge can check every guard of the request again in memory.
fn guards_can_rebind(request: &GuardedWrite, table: &TableRef) -> bool {
    let of_table = |guard: &Guard| matches!(guard, Guard::Version { table: source, valid_at: Some(_), .. } if source == table);
    request.guards.iter().all(|guard| step::is_rebindable_guard(matches!(guard, Guard::Unchanged(_)), of_table(guard)))
        && request.requires.iter().all(of_table)
}

/// Gives an effect its new valid time and, to a put, the new basis.
fn rebind_effect(effect: &mut Effect, updated: Option<Interval>, basis: Option<&Value>) {
    match effect {
        Effect::Put { valid, cells, .. } => {
            if let Some(updated) = updated { *valid = updated; }
            if let Some(value) = basis {
                cells.insert(SystemColumn::WrittenBasis.name().into(), value.clone());
            }
        }
        Effect::Delete { valid, .. } => {
            if let Some(updated) = updated { *valid = updated; }
        }
        _ => {}
    }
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

#[cfg(test)]
mod tests;
