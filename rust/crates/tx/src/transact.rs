use rtdb_value::admission::ClientAdmissionTag;
use rtdb_value::coord::HOME_OWNER;
use rtdb_typed::summary_witness::SummaryWitness;
use rtdb_typed::filter::WitnessSelection;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
pub(crate) use {
    rtdb_fold_persisted::meta::{BranchTable, CountRange, GroupedCount, IndexDefinition},
    rtdb_value::labels::Visibility,
};
use crate::transaction_api::settlement::Outcome;
use rtdb_value::labels::DecisionVisibility;
use {
    rtdb_value::{labels::LabelScope, error::{Anomaly, Result}, id::{EntityId, Place, TableRef}, time::Interval, logical::{LogicalType, TimeUnit}, ordered::StructFields, timestamp::Timestamp, value::Value, coord::Cut as Basis},
    rtdb_keys::claims::{Claim, ClaimEvidence, ClaimVerifier},
    rtdb_value::claim::ClaimRegion,
    rtdb_format::SystemColumn,
};

pub use crate::model::{
    AdapterSubmission, AnswerOwner, BindingRetirement, CatalogEffect, Cell, ClientAdmission, Decision, Declaration,
    Effects, FenceAdmission, FenceEnrollment, FenceGate, FencePremises, FiringRefusal, Frame, GrantedTime, Guard,
    GuardRound, GuardedWrite, LayoutRead, LiveWitness, OwnerJudgment, OwnerKept, OwnerKeptPartials, PlacedEntity,
    Receipt, Row, RowEffect, SideIndexDeclaration, SpanGrant, UniqueClaim, UniqueClaims, Version, When, Window,
    firing_sources_retired, recorded_admission, recorded_total_bound_refusal, reservation_deferred,
    reservation_order_refusal, reservation_refused, reservation_restored, reservation_succeeded, seal_layout_read,
};
pub(crate) use crate::model::{OpenedWitness, Span, open_layout_witness};
pub use crate::family::request::CanonicalRequest;
pub(crate) use crate::family::request::bind_custody_edep;
pub(crate) use crate::family::refusal::{adapter_refusal, adapter_refusal_of};

use crate::{errors::invalid_record, ledger::TxKey, record_effect::Effect, valid_time::ValidTime};
use rtdb_value::retry_identity::RetryIdentity;
use prost::Message as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod adapter_resolve;
pub use adapter_resolve::erasure::retained_hold_versions;
pub use adapter_resolve::retired_sources_evidence;
pub mod answer_replay;
pub use adapter_resolve::{
    ADAPTER_RECEIPT_RETENTION, OwnsTablePlace, WitnessPart, adapter_receipt_retention, indexed_guard_part, judge_unchanged_witness_parts,
    judge_witness_parts, live_witness, witness_part, witness_part_for_tables,
};
pub use rtdb_index_witness::footprint::Use;
mod candidate;
mod fences;
mod outcome;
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
mod publication;
pub(crate) mod receipts;
use receipts::{StoredReceipt, replay, unknown_receipt};
use crate::ledger::admit_key as _;
pub use receipts::{Lookup, ReceiptMatch, RetryVerdict, read_until, require_retained_staging_release};
pub use adapter_resolve::probe_single_log_descendant_bindings;
pub(crate) mod state;
pub use state::{
    AlignedReceiptReplay, Applied, PreparedAppend, RebindableAppend, ReboundAdapterPayload, ReceiptReplay, ReceiptRoute, Resolved, TransactState, read_keys_for_write,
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
    use rtdb_index::read_token::{AnswerHandle, AnswerReadToken, AnswerRecipeToken};
    let address = rtdb_unit_store::crypt::tokens::open_read_token::<AnswerReadToken>(database, keys, sealed).await?;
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
        Self::adapter_admitted(principal, submit, rtdb_value::labels::DecisionVisibility::unrestricted())
    }

    pub fn adapter_admitted(
        principal: [u8; 32], submit: rtdb_typed::submit::Submit, visibility: rtdb_value::labels::DecisionVisibility,
    ) -> Self {
        Self::typed_request(principal, submit, None, visibility)
    }

    pub fn publication_admitted(
        principal: [u8; 32], submit: rtdb_typed::submit::Submit, manifest: [u8; 32],
        tail: Option<&crate::publication::Part>, visibility: DecisionVisibility,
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
            for &index in &prefix.guards {
                let Some(rtdb_typed::submit::Guard::Unchanged { predicate, since }) = guards.get(index as usize).copied()
                    else { return Err(invalid_record()); };
                if *since > prefix.through { return Err(invalid_record()); }
                let cached = submission.staged_unchanged.entry((predicate.clone(), *since)).or_insert((prefix.through, prefix.mask));
                if prefix.through > cached.0 { *cached = (prefix.through, prefix.mask); }
            }
            for &index in &prefix.absent_guards {
                let Some(rtdb_typed::submit::Guard::Absent { predicate }) = guards.get(index as usize).copied()
                    else { return Err(invalid_record()); };
                if predicate.pinned_keys().is_some() { return Err(invalid_record()); }
                let cached = submission.staged_absent.entry(predicate.clone()).or_insert((prefix.through, prefix.mask));
                if prefix.through > cached.0 { *cached = (prefix.through, prefix.mask); }
            }
        }
        Ok(self)
    }

    fn typed_request(
        principal: [u8; 32], mut submit: rtdb_typed::submit::Submit,
        publication: Option<([u8; 32], [u8; 32])>, visibility: DecisionVisibility,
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
                principal, span: None, submit, custody_edep: None, generation_lease: None, work: None, publication_manifest, publication_intent, publication_settlement: None,
                fences: FencePremises::default(), fence_gate: None, fence_admission: None, fence_read_count: None, fence_actor: None,
                publication_live_until: None,
                staged_unchanged: Default::default(), staged_absent: Default::default(), visibility,
                witnesses: Default::default(), answers: Default::default(), owner_judgments: Default::default(), owner_indexed_guards: Default::default(), owner_kept: None,
                turn: Default::default(), unique_claims: None, closed_ancestors: false, binding_retirement: None, binding_adoption: None, hold_family: None,
            }),
            request_digest: None,
            request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
        }
    }

    pub async fn open_adapter_witnesses(
        mut self, database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing,
        answers: &dyn AnswerHolds, is_writer_bound: bool,
    ) -> Self {
        if let Some(adapter) = &mut self.adapter {
            open_adapter_guards(adapter, database, keys, answers, None, is_writer_bound).await;
        }
        self
    }

    /// Judges its key as one no receipt answers ([`crate::ledger::admit_key`]).
    pub fn admit_key(
        &self, witnessed_lower: Timestamp, meta: &DbHead,
    ) -> std::result::Result<(), crate::ledger::SubmitRefusal> {
        crate::ledger::admit_key(&self.key, witnessed_lower, meta.effective_retry_floor(), meta.history_window())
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
    pub labels: Option<&'a LabelScope>,
}

impl WriteAuthority<'_> {
    pub fn all_labels(receipt_namespace: [u8; 32]) -> Self {
        Self { receipt_namespace, labels: None }
    }
}

/// A transaction as its log carries it: its entry's `TxBatch` section embeds it, a cross-shard share carries it whole,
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
    write_admission: Option<rtdb_format::event::EventAdmission>,
    /// The firing gate's keyed source retirements, carried only by the frameless refused entry of the firing it
    /// refused with `ReactionSourcesRetired`.
    reaction_retirements: Option<rtdb_fold_persisted::history::ReactionRetirements>,
    receipt_namespace: Option<[u8; 32]>,
    admitted_at: Timestamp,
    census_moment: Timestamp,
    request: Option<CanonicalRequest>,
    /// The encoded submit frame of an adapter submission, which its record carries beside the transaction.
    adapter_frame: Option<Vec<u8>>,
    /// The Control-signed authority used at the original issuer decision.
    /// Whether its receipt row lies at a place the applying shard does not own, so applying it writes no receipt row
    /// (SHARD-v1 §9 step 2): set only by [`ResolvedTransact::retaining_places`]; false in every record a log holds.
    receipt_elsewhere: bool,
    /// The rows whose armed deadlines in its submit frame lie at a place the applying shard does not own, which applying
    /// it must not arm (SHARD-v2 R12, §4): a cross-shard share carries the whole frame, so each participant arms only
    /// the deadlines of its own rows. Set by the share fold; empty in every record a log holds.
    foreign_deadlines: BTreeSet<rtdb_history::row_deadline::RowAddress>,
    /// The shard applying it, whose partial settles the kept events it carries (SHARD-v2 R44): an event is settled only by
    /// the shard it names as the owner of its row's cell. `None` is home, or an unplaced database's writer. Set only by
    /// [`ResolvedTransact::with_kept_owner`] where a shard folds a share or a global; absent from every record a log holds.
    kept_owner: Option<u32>,
    /// The metadata sections of the entry this record was read from, which staging it again must build alike (Pass B
    /// §3.4): set only by [`EntryBatch::read`]; absent from a record decided here or carried whole by a
    /// cross-shard share.
    appended: Option<MetadataSections>,
}

impl ResolvedTransact {
    /// A single-table ordinary put or delete batch whose effects can be rebound to a later position and system time.
    /// Keep all reads bounded so the judge can validate conflicts purely in memory.
    fn order_independent_row<'a>(&self, request: &'a GuardedWrite) -> Option<&'a TableRef> {
        let receipt = &self.receipt;
        if request.adapter.is_some()
            || crate::time_window::TimeWindow::of(request) != crate::time_window::TimeWindow::OPEN
            || request.window.not_before.is_some() || request.anchor != Place::Home
            || !request.otherwise.is_empty() || !request.then.catalog.is_empty()
            || !matches!(receipt.outcome, Outcome::Then) || receipt.replayed || receipt.erasure.is_some()
            || receipt.adapter.is_some() || receipt.reservation_guard.is_some() || receipt.extension.is_some()
            || !receipt.cancelled_deadlines.is_empty()
            || !self.metadata.is_empty() || !self.dated_units.is_empty() || self.reaction_retirements.is_some()
            || self.adapter_frame.is_some() || self.receipt_elsewhere || !self.foreign_deadlines.is_empty()
            || self.kept_owner.is_some() || self.appended.is_some()
        {
            return None;
        }
        let table = match request.then.rows.as_slice() {
            [RowEffect::Put { table, rows, if_absent: false }]
                if !rows.is_empty()
                    && self.effects.len() == rows.len()
                    && self.effects.iter().all(|effect| matches!(
                        effect,
                        Effect::Put { table: target, cells, .. }
                            if target == table && cells.contains_key(SystemColumn::WrittenBasis.name())
                    )) =>
            {
                if rows.iter().any(|row| {
                    row.cells.contains_key(rtdb_typed::model::UNITS)
                        || row.cells.values().any(|cell| !matches!(cell, Cell::Value(_)))
                }) {
                    return None;
                }
                table
            }
            [RowEffect::Delete { table, ids, .. }]
                if !ids.is_empty()
                    && self.effects.len() == ids.len()
                    && self.effects.iter().all(|effect| matches!(
                        effect,
                        Effect::Delete { table: target, .. } if target == table
                    )) =>
            {
                table
            }
            _ => return None,
        };
        if db_writer::application_event_table(&self.effects[0]).is_none() || db_writer::typed_data_table(table) {
            return None;
        }
        let guards_ok = request.guards.iter().all(|guard| {
            matches!(guard, Guard::Unchanged(_))
                || matches!(guard, Guard::Version { table: source, valid_at: Some(_), .. } if source == table)
        });
        let requires_ok = request.requires.iter().all(|guard| {
            matches!(guard, Guard::Version { table: source, valid_at: Some(_), .. } if source == table)
        });
        (guards_ok && requires_ok).then_some(table)
    }

    fn rebind_order(
        &mut self, cut: rtdb_value::coord::TimedCut, now: Timestamp, census_moment: Timestamp,
        valid_times: Option<&[Interval]>,
    ) {
        self.receipt.basis = cut.basis;
        self.receipt.system_time = cut.system_time;
        self.admitted_at = now;
        self.census_moment = census_moment;
        let basis_value = matches!(self.effects.first(), Some(Effect::Put { .. }))
            .then(|| Value::Binary(cut.basis.to_bytes().to_vec()));
        for (index, effect) in self.effects.iter_mut().enumerate() {
            match effect {
                Effect::Put { valid, cells, .. } => {
                    if let Some(updated) = valid_times { *valid = updated[index]; }
                    if let Some(value) = basis_value.as_ref() {
                        cells.insert(SystemColumn::WrittenBasis.name().into(), value.clone());
                    }
                }
                Effect::Delete { valid, .. } => {
                    if let Some(updated) = valid_times { *valid = updated[index]; }
                }
                _ => {}
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn rebind_adapter_order(
        &mut self,
        cut: rtdb_value::coord::TimedCut,
        now: Timestamp,
        census_moment: Timestamp,
        encoded_frame: Vec<u8>,
        from_commit: Interval,
        changes_effect_offsets: &[(usize, usize)],
        index_effect_indices: &[usize],
        appended: Option<MetadataSections>,
    ) {
        let digest = rtdb_typed::submit::batch_digest(&encoded_frame);
        self.receipt.basis = cut.basis;
        self.receipt.system_time = cut.system_time;
        if let Some(rtdb_typed::submit::Evidence::Applied { batch_digest, head, .. }) = &mut self.receipt.adapter {
            *batch_digest = digest;
            *head = rtdb_typed::submit::Head {
                cut: rtdb_value::coord::LogCut {
                    log: rtdb_value::coord::LogId::of(cut.basis.database),
                    through: rtdb_value::coord::Version(cut.basis.position()),
                },
                time: Some(cut.system_time),
            };
        }
        self.admitted_at = now;
        self.census_moment = census_moment;
        self.adapter_frame = Some(encoded_frame);
        self.appended = appended;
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
        let new_pos_bytes = cut.basis.position().to_be_bytes();
        for &(index, pos_offset) in changes_effect_offsets {
            if let Some(Effect::Put { valid, cells, .. }) = self.effects.get_mut(index) {
                *valid = from_commit;
                if let Some(Value::Binary(bytes)) = cells.get_mut("_id") {
                    bytes[pos_offset..pos_offset + 8].copy_from_slice(&new_pos_bytes);
                }
            }
        }
    }

    /// The ordered admission uses the request key, writer clock and canonical fingerprint.
    pub fn admission(&self) -> (&[u8], Timestamp, [u8; 32]) {
        (self.receipt.key.as_bytes(), self.admitted_at, self.fingerprint)
    }

    /// The recorded instant that weights this batch's census deltas.
    pub fn census_moment(&self) -> Timestamp { self.census_moment }

    pub fn canonical_request(&self) -> Option<&CanonicalRequest> { self.request.as_ref() }

    /// The place its receipt row is anchored at: the one its request named, else `Home`.
    pub fn anchor(&self) -> Place { self.request.as_ref().map_or(Place::Home, CanonicalRequest::anchor) }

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

    /// The rows it removes, whose row deadlines end with it ([`db_writer::row_removals`]).
    pub fn row_removals(&self) -> rtdb_row_deadlines::RowRemovals {
        let cut = Cut { basis: self.receipt.basis, system_time: self.receipt.system_time };
        db_writer::row_removals(cut, &self.metadata, &self.effects)
    }



    /// Whether this resolved branch carries an R114 definition, drop or named global edit.
    pub fn carries_r114_global(&self) -> bool {
        !self.metadata.defines().is_empty() || self.metadata.sets_globals()
    }

    /// The placement classes it declares (SHARD-v1 §7): what a shard other than home folds into its table catalog when
    /// it applies this transaction as home's global record (V6), keying and routing the tables' rows by them from then on.
    pub fn declared_placements(&self) -> BTreeMap<TableRef, rtdb_value::id::PlacementClass> {
        self.effects.iter().filter_map(|effect| match effect {
            Effect::Place { table, placement } => Some((table.clone(), placement.clone())),
            _ => None,
        }).collect()
    }


    /// Whether applying it writes no receipt row, its anchor place lying outside the shard that applies it.
    pub fn receipt_elsewhere(&self) -> bool { self.receipt_elsewhere }

    /// This record applied by shard `owner`, which settles only the kept events whose row's cell it owns (SHARD-v2 R44).
    pub fn with_kept_owner(mut self, owner: u32) -> Self {
        self.kept_owner = Some(owner);
        self
    }

    /// The shard whose partial the kept events this record carries settle into when it applies them: home where unset.
    pub(crate) fn kept_owner(&self) -> u32 {
        self.kept_owner.unwrap_or(HOME_OWNER)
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
            | Effect::CensusIndex { .. } | Effect::FamilyErase { .. } | Effect::FoldExpired { .. }
            | Effect::BindingPremise { .. } | Effect::LineageAttach(_) => None,
        }).collect()
    }

    /// Whether it changes anything other than individual rows: an erase, a placement class or its metadata.
    pub fn has_non_row_writes(&self) -> bool {
        !self.metadata.is_empty()
            || self.effects.iter().any(|effect| matches!(effect, Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::EraseVersions { .. }
                | Effect::FamilyErase { .. } | Effect::Place { .. }
                | Effect::BindingPremise { .. } | Effect::LineageAttach(_)))
    }

    pub fn erases(&self) -> bool { self.effects.iter().any(Effect::is_erase) }

    /// The exact protection generations purged by the committed arm, to publish with its family closure.
    pub fn purged_generations(&self) -> Result<rtdb_value::unit_digest::PurgedGenerations> {
        let Some(rtdb_typed::submit::Evidence::Applied { branch, erasures, .. }) = &self.receipt.adapter else {
            return Ok(Default::default());
        };
        if erasures.is_empty() { return Ok(Default::default()); }
        let request = self.request.as_ref().ok_or_else(invalid_record)?.decode()?;
        let (_, submit) = request.adapter_submit().ok_or_else(invalid_record)?;
        let ops = submit.selected_ops(*branch).ok_or_else(invalid_record)?;
        Ok(rtdb_typed::generation_floor::purged_generations(ops))
    }

    pub fn with_extension(mut self, extension: Option<Vec<u8>>) -> Self {
        self.receipt.extension = extension;
        self
    }

    pub fn receipt(&self) -> &Receipt { &self.receipt }

    /// The write admission carried by the committed transaction entry.
    pub(crate) fn into_write_admission(self) -> Option<rtdb_format::event::EventAdmission> {
        self.write_admission
    }

    pub fn tx_key(&self) -> TxKey {
        TxKey { namespace: self.receipt_namespace, key: self.receipt.key.clone() }
    }

    pub fn immediate_clear_cut(&self) -> Option<Cut> {
        (self.receipt.erasure.is_none()
            && self.receipt_namespace.is_none()
            && matches!(self.receipt.outcome, Outcome::Then | Outcome::Otherwise { .. } | Outcome::Refused { .. }))
            .then_some(Cut { basis: self.receipt.basis, system_time: self.receipt.system_time })
    }

    pub fn receipt_namespace(&self) -> Option<[u8; 32]> { self.receipt_namespace }
}

impl crate::typed::bound_places::BoundReplayRecord for ResolvedTransact {
    fn effects(&self) -> &[Effect] { &self.effects }

    fn row_addresses(&self) -> Option<&rtdb_fold_persisted::sections::RowAddresses> { self.row_addresses() }
}

fn feature_required(feature: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FEATURE_REQUIRED, format!("Required feature {feature} is unavailable"))
}

#[cfg(test)]
mod tests;
